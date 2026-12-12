import json
import tomllib
from pathlib import Path

import aiohttp
from loguru import logger
from utils.decorators import schedule
from utils.plugin_base import PluginBase
from WechatAPI.Client import WechatAPIClient

from plugins.LinkAI.client import LinkAIClient

_CFG_PATH = Path(__file__).parent / "config.toml"
_LINKAI_CFG_PATH = Path(__file__).parent.parent / "LinkAI" / "config.toml"
_STATE_PATH = Path(__file__).parent.parent.parent / "data" / "finder_reply_state.json"
_GEWE_DIR = Path("/run/gewe")


def _read_secret(name, default=""):
    try:
        return (_GEWE_DIR / name).read_text().strip()
    except Exception:
        return default


class FinderReply(PluginBase):
    name = "FinderReply"
    description = "视频号私信轮询接收与自动回复"
    author = "david"
    version = "1.1.0"
    priority = 60

    def __init__(self):
        super().__init__()
        try:
            cfg = self._load_config()
            self.enable = cfg.get("enable", True)
        except Exception as e:
            logger.error(f"FinderReply: 读取配置失败: {e}")
            self.enable = False
        try:
            with open(_LINKAI_CFG_PATH, "rb") as f:
                lcfg = tomllib.load(f)
            self.client = LinkAIClient(
                api_key=lcfg.get("api-key", ""),
                base_url=lcfg.get("base-url", "https://api.link-ai.tech"),
                app_code=lcfg.get("app-code", "42RTAKcw"),
            )
        except Exception as e:
            logger.error(f"FinderReply: 初始化LinkAI客户端失败: {e}")
            self.client = None

    @staticmethod
    def _load_config():
        with open(_CFG_PATH, "rb") as f:
            return tomllib.load(f)

    @staticmethod
    def _load_state():
        try:
            with open(_STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    @staticmethod
    def _save_state(state):
        try:
            _STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
            with open(_STATE_PATH, "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False)
        except Exception as e:
            logger.error(f"FinderReply: 保存状态失败: {e}")

    # ---- gewe 直连 API ----
    async def _gewe_post(self, route, payload):
        base = _read_secret("base_url", "https://api.geweapi.com")
        token = _read_secret("token")
        payload = {"appId": _read_secret("app_id"), **payload}
        headers = {"X-GEWE-TOKEN": token, "Content-Type": "application/json"}
        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(base + route, json=payload, headers=headers) as resp:
                return await resp.json(content_type=None)

    @staticmethod
    def _parse_sync(resp):
        """兼容两种返回：ret=200 时 data.list / data.keyBuff；
        ret=500(空增量) 时 data.detail 为内层JSON字符串，含 key_bUff.buffer。"""
        if not isinstance(resp, dict):
            return [], None
        data = resp.get("data") or {}
        if resp.get("ret") == 200:
            return data.get("list", []) or [], data.get("keyBuff")
        detail = data.get("detail")
        if isinstance(detail, str):
            try:
                inner = json.loads(detail)
            except Exception:
                return [], None
            inner_data = inner.get("data") or {}
            kb = (inner_data.get("key_bUff") or {}).get("buffer")
            return inner_data.get("list", []) or [], kb
        return [], None

    @schedule('interval', seconds=30)
    async def poll_finder_messages(self, bot: WechatAPIClient):
        try:
            cfg = self._load_config()
            self.enable = cfg.get("enable", True)
        except Exception:
            return
        if not self.enable or self.client is None:
            return
        if not getattr(bot, "wxid", None):
            return

        state = self._load_state()
        is_first_run = "keyBuff" not in state
        key_buff = state.get("keyBuff", "")
        replied = set(state.get("replied", []))
        counts = state.get("counts", {})
        max_replies = int(cfg.get("max-replies-per-session", 5))

        try:
            resp = await self._gewe_post("/gewe/v2/api/finder/syncPrivateLetterMsg",
                                         {"keyBuff": key_buff})
            msg_list, new_key_buff = self._parse_sync(resp)
        except Exception as e:
            logger.error(f"FinderReply: 同步私信失败: {e}")
            return

        if is_first_run:
            # 首次运行只建立水位，不对历史消息批量回复
            for item in msg_list:
                msg = (item.get("content", {}) or {}).get("msg", {}) or {}
                mid = str(msg.get("NewMsgId", ""))
                if mid:
                    replied.add(mid)
            if new_key_buff:
                state["keyBuff"] = new_key_buff
            state["replied"] = list(replied)[-500:]
            state["counts"] = counts
            self._save_state(state)
            logger.info(f"FinderReply: 首次同步完成，记录 {len(msg_list)} 条历史消息水位，不做回复")
            return

        for item in msg_list:
            content = item.get("content", {}) or {}
            msg = content.get("msg", {}) or {}
            session_id = content.get("msgSessionId", "") or ""
            is_sender = content.get("isSender", 0)
            msg_type = msg.get("MsgType", 0)
            new_msg_id = str(msg.get("NewMsgId", ""))
            from_user = (msg.get("FromUserName", {}) or {}).get("string", "")
            to_user = (msg.get("ToUserName", {}) or {}).get("string", "")
            text = (msg.get("Content", {}) or {}).get("string", "")

            if not new_msg_id or new_msg_id in replied:
                continue
            replied.add(new_msg_id)
            if is_sender != 0:
                continue
            if msg_type != 1 or not text.strip():
                logger.info(f"FinderReply: 收到非文本私信(MsgType={msg_type})，暂不回复")
                continue
            if max_replies > 0 and counts.get(session_id, 0) >= max_replies:
                logger.info(f"FinderReply: 会话已达自动回复上限({max_replies})，跳过")
                continue

            reply = await self._gen_reply(cfg, text.strip())
            if not reply:
                continue
            try:
                send_resp = await self._gewe_post(
                    "/gewe/v2/api/finder/postPrivateLetter",
                    {"content": reply, "toUserName": from_user,
                     "myUserName": to_user, "msgSessionId": session_id})
                if isinstance(send_resp, dict) and send_resp.get("ret") == 200:
                    counts[session_id] = counts.get(session_id, 0) + 1
                    logger.info(f"FinderReply: 已回复视频号私信: {text[:30]}")
                else:
                    logger.error(f"FinderReply: 回复私信失败: {str(send_resp)[:120]}")
            except Exception as e:
                logger.error(f"FinderReply: 回复私信异常: {e}")

        if new_key_buff:
            state["keyBuff"] = new_key_buff
        state["replied"] = list(replied)[-500:]
        state["counts"] = counts
        self._save_state(state)

    async def _gen_reply(self, cfg, text):
        prompt = cfg.get("prompt", "你是微信视频号的自动客服，请简洁友好地回答用户的私信问题。")
        try:
            result = await self.client.chat([
                {"role": "system", "content": prompt},
                {"role": "user", "content": text},
            ])
            return (getattr(result, "text", "") or "").strip() or None
        except Exception as e:
            logger.error(f"FinderReply: LinkAI调用失败: {e}")
            return None
