import tomllib
from pathlib import Path

from loguru import logger
from utils.decorators import on_text_message
from utils.plugin_base import PluginBase
from WechatAPI.Client import WechatAPIClient

from plugins.LinkAI.client import LinkAIClient

_NO_REPLY = "NO_REPLY"
_CFG_PATH = Path(__file__).parent / "config.toml"
_LINKAI_CFG_PATH = Path(__file__).parent.parent / "LinkAI" / "config.toml"


class ProxyReply(PluginBase):
    name = "ProxyReply"
    description = "群聊中有人@或提到指定人员并向其提问时，代其回复"
    author = "david"
    version = "1.0.0"
    priority = 45

    def __init__(self):
        super().__init__()
        try:
            cfg = self._load_config()
            self.enable = cfg.get("enable", True)
        except Exception as e:
            logger.error(f"ProxyReply: 读取配置失败: {e}")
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
            logger.error(f"ProxyReply: 初始化LinkAI客户端失败: {e}")
            self.client = None

    @staticmethod
    def _load_config():
        with open(_CFG_PATH, "rb") as f:
            return tomllib.load(f)

    @on_text_message(priority=45)
    async def handle(self, bot, message):
        if not self.enable or self.client is None:
            return True
        if not message.get("IsGroup", False):
            return True
        content = (message.get("Content") or "").strip()
        if not content:
            return True
        sender_wxid = message.get("SenderWxid", "") or ""
        from_wxid = message.get("FromWxid", "") or ""
        bot_wxid = getattr(bot, "wxid", "") or ""

        # 每条消息热重读配置：增删人员/关键字即时生效，无需重启容器
        try:
            cfg = self._load_config()
            self.enable = cfg.get("enable", True)
        except Exception:
            return True
        targets = cfg.get("targets", []) or []

        for target in targets:
            if not target.get("enabled", True):
                continue
            name = str(target.get("name", "")).strip()
            keywords = [str(k).strip() for k in target.get("keywords", []) if str(k).strip()]
            wxids = [str(w).strip() for w in target.get("wxids", []) if str(w).strip()]
            if not name or not keywords:
                continue
            # 本人保护：被代答者自己发的消息不处理
            if sender_wxid and sender_wxid in wxids:
                continue
            # bot自己发的消息不处理（防止自我循环）
            if sender_wxid and sender_wxid == bot_wxid:
                continue
            hit = next((k for k in keywords if k in content), None)
            if not hit:
                continue
            reply = await self._proxy_answer(name, content)
            if reply:
                await bot.send_text_message(from_wxid, reply)
                logger.info(f"ProxyReply: 代{name}回复群消息(群:{from_wxid}, 发送者:{sender_wxid})")
                return False
            logger.debug(f"ProxyReply: 命中关键字'{hit}'，判定非向{name}提问，不代答")
            return True
        return True

    async def _proxy_answer(self, name, text):
        system = (
            f"你在微信群聊中。下面是一条群成员的消息，其中提到了{name}。\n"
            f"请先判断这条消息是否是在向{name}提问、咨询、求助或需要{name}回应。\n"
            f"如果不是（例如只是提到{name}的名字、闲聊、转述、@其他人），请只回复：{_NO_REPLY}\n"
            f"如果是在向{name}提问，请直接以{name}本人的口吻给出简洁实用的回答，"
            f"不要提及你在代为回复，不要添加任何前缀或署名。"
        )
        try:
            result = await self.client.chat([
                {"role": "system", "content": system},
                {"role": "user", "content": text},
            ])
            reply = (getattr(result, "text", "") or "").strip()
            if not reply or _NO_REPLY in reply[:40]:
                return None
            return reply
        except Exception as e:
            logger.error(f"ProxyReply: LinkAI调用失败: {e}")
            return None
