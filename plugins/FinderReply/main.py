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
    description = "视频号私信/评论轮询接收与自动回复"
    author = "david"
    version = "1.2.0"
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
            sec = lcfg.get("LinkAI", lcfg)  # api-key在[LinkAI]段下，兼容顶层写法
            self.client = LinkAIClient(
                api_key=sec.get("api-key", ""),
                base_url=sec.get("base-url", "https://api.link-ai.tech"),
                app_code=sec.get("app-code", "42RTAKcw"),
            )
        except Exception as e:
            logger.error(f"FinderReply: 初始化LinkAI客户端失败: {e}")
            self.client = None
        self._my_finder = None  # 缓存自己的视频号username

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
        timeout = aiohttp.ClientTimeout(total=25)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(base + route, json=payload, headers=headers) as resp:
                return await resp.json(content_type=None)

    async def _get_my_finder(self):
        if self._my_finder:
            return self._my_finder
        resp = await self._gewe_post("/gewe/v2/api/finder/getProfile", {})
        data = resp.get("data") or {}
        self._my_finder = data.get("mainFinderUsername")
        return self._my_finder

    @staticmethod
    def _parse_sync(resp):
        """私信同步：兼容 ret=200 的 data.list 与 ret=500(空增量) detail 内层JSON。"""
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

    # ---- 私信轮询 ----
    async def _poll_private_letters(self, cfg, state):
        replied = set(state.get("replied", []))
        counts = state.get("counts", {})
        max_replies = int(cfg.get("max-replies-per-session", 5))
        is_first_run = "keyBuff" not in state
        key_buff = state.get("keyBuff", "")

        resp = await self._gewe_post("/gewe/v2/api/finder/syncPrivateLetterMsg",
                                     {"keyBuff": key_buff})
        msg_list, new_key_buff = self._parse_sync(resp)

        if is_first_run:
            for item in msg_list:
                msg = (item.get("content", {}) or {}).get("msg", {}) or {}
                mid = str(msg.get("NewMsgId", ""))
                if mid:
                    replied.add(mid)
            if new_key_buff:
                state["keyBuff"] = new_key_buff
            state["replied"] = list(replied)[-500:]
            state["counts"] = counts
            logger.info(f"FinderReply: 私信首次同步完成，记录 {len(msg_list)} 条历史水位，不回复")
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
                logger.info(f"FinderReply: 私信会话已达自动回复上限({max_replies})，跳过")
                continue

            reply = await self._gen_reply(cfg.get("prompt", ""), text.strip())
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

    # ---- 评论轮询 ----
    async def _poll_comments(self, cfg, state, my_finder):
        replied = set(state.get("comment_replied", []))
        video_counts = state.get("comment_counts", {})
        max_per_video = int(cfg.get("max-replies-per-video", 20))
        is_first_run = "comment_init" not in state

        resp = await self._gewe_post("/gewe/v2/api/finder/mentionList", {
            "myUserName": my_finder, "myRoleType": 3, "lastBuff": "", "reqScene": 4})
        data = resp.get("data") or {}
        mentions = (data.get("list") or {}).get("mentions") or []
        mentions.sort(key=lambda x: x.get("createtime", 0))

        if is_first_run:
            for m in mentions:
                replied.add(str(m.get("mentionId", "")))
            state["comment_replied"] = list(replied)[-500:]
            state["comment_counts"] = video_counts
            state["comment_init"] = True
            logger.info(f"FinderReply: 评论首次同步完成，记录 {len(mentions)} 条历史水位，不回复")
            return

        new_mentions = [m for m in mentions
                        if str(m.get("mentionId", "")) and str(m.get("mentionId", "")) not in replied]
        if not new_mentions:
            return

        # 拉取自己主页视频，建立 objectId -> 视频信息 映射（评论回复需要sessionBuffer等）
        video_map = {}
        try:
            up = await self._gewe_post("/gewe/v2/api/finder/userPage",
                                       {"toUserName": my_finder, "lastBuffer": "", "maxId": 0})
            for v in ((up.get("data") or {}).get("object") or []):
                video_map[str(v.get("id"))] = v
        except Exception as e:
            logger.error(f"FinderReply: 获取视频列表失败: {e}")
            return

        for m in new_mentions:
            mid = str(m.get("mentionId", ""))
            nickname = m.get("nickname") or ((m.get("contact") or {}).get("contact") or {}).get("nickname", "")
            comment_text = (m.get("mentionContent") or "").strip()
            obj_id = str(m.get("refObjectId", ""))
            if not comment_text:
                replied.add(mid)  # 明确跳过：标记防重复
                logger.info("FinderReply: 评论无文本内容，跳过")
                continue
            if max_per_video > 0 and video_counts.get(obj_id, 0) >= max_per_video:
                replied.add(mid)
                logger.info(f"FinderReply: 视频 {obj_id} 评论回复已达上限({max_per_video})，跳过")
                continue
            video = video_map.get(obj_id)
            if not video:
                # 可能是userPage未翻页到该视频，下轮重试，不标记
                logger.error(f"FinderReply: 找不到评论对应视频 {obj_id}，下轮重试")
                continue

            prompt = cfg.get("comment-prompt", "")
            user_msg = f"观众 {nickname} 评论了你的视频：{comment_text}"
            reply = await self._gen_reply(prompt, user_msg)
            if not reply:
                continue
            try:
                send_resp = await self._gewe_post("/gewe/v2/api/finder/comment", {
                    "content": reply,
                    "objectId": m.get("refObjectId"),
                    "sessionBuffer": video.get("sessionBuffer"),
                    "objectNonceId": video.get("objectNonceId"),
                    "opType": 0,
                    "myUserName": my_finder,
                    "myRoleType": 3,
                    "replyUserName": m.get("username"),
                    "refCommentId": m.get("refCommentId"),
                    "rootCommentId": m.get("refCommentId"),
                    "commentId": str(m.get("mentionId")),
                    "proxyIp": "",
                })
                if isinstance(send_resp, dict) and send_resp.get("ret") == 200:
                    replied.add(mid)  # 成功才标记
                    video_counts[obj_id] = video_counts.get(obj_id, 0) + 1
                    logger.info(f"FinderReply: 已回复 {nickname} 的评论: {comment_text[:20]}")
                else:
                    logger.error(f"FinderReply: 回复评论失败: {str(send_resp)[:120]}")
            except Exception as e:
                logger.error(f"FinderReply: 回复评论异常: {e}")

        state["comment_replied"] = list(replied)[-500:]
        state["comment_counts"] = video_counts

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
        try:
            if cfg.get("private-letter-enable", True):
                await self._poll_private_letters(cfg, state)
        except Exception as e:
            logger.error(f"FinderReply: 私信轮询异常: {e}")
        try:
            if cfg.get("comment-reply-enable", True):
                my_finder = await self._get_my_finder()
                if my_finder:
                    await self._poll_comments(cfg, state, my_finder)
                else:
                    logger.error("FinderReply: 未获取到自己的视频号username")
        except Exception as e:
            logger.error(f"FinderReply: 评论轮询异常: {e}")
        self._save_state(state)

    async def _gen_reply(self, prompt, user_msg):
        try:
            result = await self.client.chat([
                {"role": "system", "content": prompt or "请简洁友好地回复。"},
                {"role": "user", "content": user_msg},
            ])
            return (getattr(result, "text", "") or "").strip() or None
        except Exception as e:
            logger.error(f"FinderReply: LinkAI调用失败: {e}")
            return None
