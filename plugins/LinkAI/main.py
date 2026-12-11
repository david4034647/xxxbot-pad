"""LinkAI GeWe conversation plugin.

Bridges XYBot/GeWe message events to the LinkAI chat / summary / transcription
endpoints.  State is held in :class:`plugins.LinkAI.conversation.ConversationStore`;
replies are dispatched through :class:`plugins.LinkAI.media.MediaDispatcher`.

The plugin does NOT start any FastAPI / HTTP server.  Media URLs are produced
via the deployment-supplied :class:`deploy.gewe.media_store.TemporaryMediaStore`
which is served separately by the GeWe receiver process.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import os
import re
import tomllib
import xml.etree.ElementTree as ET
from typing import Any, Awaitable, Callable
from urllib.parse import urlparse

from loguru import logger

from utils.decorators import (
    on_article_message,
    on_at_message,
    on_file_message,
    on_image_message,
    on_text_message,
    on_voice_message,
)
from utils.plugin_base import PluginBase

from plugins.LinkAI.client import ChatResult, LinkAIClient, LinkAIError
from plugins.LinkAI.conversation import ConversationStore
from plugins.LinkAI.media import (
    MediaDispatcher,
    MediaDispatchError,
    extract_reply,
    mp3_to_silk,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------


_DEFAULT_CONFIG: dict[str, Any] = {
    "enable": True,
    "api-key": "",
    "base-url": "https://api.link-ai.tech",
    "app-code": "42RTAKcw",
    "trigger-prefix": "/ai",
    "max-context-messages": 300,
    "max-context-tokens": 32000,
    "image-cache-seconds": 300,
    "default-image-prompt": "请详细描述这张图片",
    "request-timeout-seconds": 180,
    "http-proxy": "",
    "voice": "",
}

# Pending-media cache keys.
_PENDING_IMAGE = "image"
_PENDING_VOICE = "voice"
_PENDING_FILE = "file"
_PENDING_LINK = "link"

# Pending-media TTL (seconds).  Matches image-cache-seconds default.
_PENDING_TTL = 300.0

# Maximum image size we will try to upload (10 MiB).
_MAX_IMAGE_BYTES = 10 * 1024 * 1024

# Maximum file size we will try to summarize (50 MiB).
_MAX_FILE_BYTES = 50 * 1024 * 1024


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _field(message: Any, name: str, default: Any = None) -> Any:
    """Read a field from a message that may be a dict or an object.

    XYBot ``EventManager.emit`` passes ``copy.deepcopy(message)`` where
    ``message`` is a plain ``dict``.  Legacy test doubles use attribute
    access.  This helper supports both shapes so handlers work regardless
    of the caller.
    """
    if isinstance(message, dict):
        return message.get(name, default)
    return getattr(message, name, default)


def _safe_exc_message(exc: Exception, api_key: str = "") -> str:
    """Return a sanitized exception message safe for logging.

    Strips the API key and any URL query parameters (which may contain
    signed tokens) from the message.  Falls back to the exception class
    name if the message is empty after sanitization.
    """
    msg = getattr(exc, "message", None) or str(exc) or exc.__class__.__name__
    # Remove API key.
    if api_key:
        msg = msg.replace(api_key, "***")
    # Remove URL query strings (signed URLs).
    msg = re.sub(r"https?://\S*\?\S*", "<url-redacted>", msg)
    # Cap length.
    if len(msg) > 200:
        msg = msg[:200] + "..."
    return msg


def _is_http_url(text: str) -> bool:
    """Return True if ``text`` is exactly one valid HTTP(S) URL."""
    if not isinstance(text, str):
        return False
    text = text.strip()
    if not text:
        return False
    if " " in text or "\n" in text or "\t" in text:
        return False
    try:
        parsed = urlparse(text)
    except Exception:  # noqa: BLE001
        return False
    if parsed.scheme not in ("http", "https"):
        return False
    if not parsed.netloc:
        return False
    return True


def _is_valid_https_url(url: str) -> bool:
    """Return True if ``url`` is a well-formed HTTPS URL with a nonempty host."""
    if not isinstance(url, str) or not url:
        return False
    try:
        parsed = urlparse(url)
    except Exception:  # noqa: BLE001
        return False
    return parsed.scheme == "https" and bool(parsed.netloc)


def _decode_image_payload(content: Any) -> bytes | None:
    """Decode an XYBot image ``Content`` field into raw bytes.

    XYBot may supply either a base64 string or raw bytes (GeWe).  Returns
    ``None`` on any decode / validation failure.
    """
    if content is None:
        return None
    if isinstance(content, (bytes, bytearray, memoryview)):
        data = bytes(content)
        return data if data else None
    if not isinstance(content, str):
        return None
    text = content.strip()
    if not text:
        return None
    try:
        data = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        return None
    return data if data else None


def _looks_like_wav(data: bytes) -> bool:
    return len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE"


def _looks_like_mp3(data: bytes) -> bool:
    if len(data) < 3:
        return False
    if data[:3] == b"ID3":
        return True
    # MPEG audio frame sync: 0xFF Ex (where x has top 3 bits set).
    return data[0] == 0xFF and (data[1] & 0xE0) == 0xE0


def _detect_image_mime(data: bytes) -> tuple[str, str]:
    """Detect image MIME type and file extension from magic bytes.

    Returns ``(content_type, extension)``.  Defaults to PNG for unknown
    signatures.
    """
    if len(data) >= 3 and data[:3] == b"\xff\xd8\xff":
        return "image/jpeg", ".jpg"
    if len(data) >= 8 and data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png", ".png"
    if len(data) >= 6 and data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif", ".gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp", ".webp"
    return "image/png", ".png"


async def _default_silk_decoder(data: bytes) -> bytes:
    """Decode raw Silk bytes to WAV using :mod:`pysilk`."""
    import pysilk  # Local import so tests do not require pysilk.

    return await pysilk.async_decode(data, to_wav=True)


# ---------------------------------------------------------------------------
# Plugin
# ---------------------------------------------------------------------------


class LinkAI(PluginBase):
    """LinkAI 对话插件（李承泽）。"""

    description = "LinkAI 对话插件 by 李承泽"
    author = "李承泽"
    version = "1.0.0"
    is_ai_platform = True

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    def __init__(
        self,
        *,
        config: dict[str, Any] | None = None,
        config_path: str | None = None,
        client: Any = None,
        store: ConversationStore | None = None,
        media_store: Any = None,
        silk_decoder: Callable[[bytes], Awaitable[bytes]] | None = None,
        mp3_to_silk_converter: Callable[[bytes], Awaitable[tuple[bytes, int]]] | None = None,
    ) -> None:
        super().__init__()

        # ----- configuration -----
        cfg = self._load_config(config=config, config_path=config_path)
        self._config = cfg
        self.enable = bool(cfg.get("enable", True))
        self.enabled = self.enable  # PluginBase uses ``enabled``.
        self._api_key = str(cfg.get("api-key", "") or "")
        self._base_url = str(cfg.get("base-url", _DEFAULT_CONFIG["base-url"]))
        self._app_code = str(cfg.get("app-code", _DEFAULT_CONFIG["app-code"]))
        self._trigger_prefix = str(cfg.get("trigger-prefix", _DEFAULT_CONFIG["trigger-prefix"]))
        self._max_messages = int(cfg.get("max-context-messages", 300))
        self._max_tokens = int(cfg.get("max-context-tokens", 32000))
        self._image_cache_seconds = float(cfg.get("image-cache-seconds", 300))
        self._default_image_prompt = str(
            cfg.get("default-image-prompt", _DEFAULT_CONFIG["default-image-prompt"])
        )
        self._request_timeout = float(cfg.get("request-timeout-seconds", 180))
        self._http_proxy = str(cfg.get("http-proxy", "") or "")
        self._voice = str(cfg.get("voice", "") or "") or None

        # ----- dependencies (lazy in production) -----
        self._client = client
        self._store = store if store is not None else ConversationStore(
            max_messages=self._max_messages, max_tokens=self._max_tokens
        )
        self._media_store = media_store
        self._media_store_attempted = media_store is not None
        self._silk_decoder = silk_decoder if silk_decoder is not None else _default_silk_decoder
        self._mp3_to_silk = (
            mp3_to_silk_converter if mp3_to_silk_converter is not None else mp3_to_silk
        )
        self._dispatcher: MediaDispatcher | None = None

    # ------------------------------------------------------------------
    # Config loading
    # ------------------------------------------------------------------

    @staticmethod
    def _load_config(
        *,
        config: dict[str, Any] | None,
        config_path: str | None,
    ) -> dict[str, Any]:
        """Resolve plugin configuration.

        Priority: explicit ``config`` dict > ``config_path`` > default
        ``config.toml`` next to this file.  Missing file yields defaults
        (plugin will report a configuration error when triggered).
        """
        if config is not None:
            merged = dict(_DEFAULT_CONFIG)
            merged.update(config)
            return merged

        path = config_path
        if path is None:
            path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.toml")

        merged = dict(_DEFAULT_CONFIG)
        try:
            with open(path, "rb") as fh:
                data = tomllib.load(fh)
        except FileNotFoundError:
            return merged
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: failed to load config {}: {}", path, exc.__class__.__name__)
            return merged

        section = data.get("LinkAI", {}) if isinstance(data, dict) else {}
        if isinstance(section, dict):
            merged.update(section)
        return merged

    # ------------------------------------------------------------------
    # Lazy builders
    # ------------------------------------------------------------------

    def _ensure_client(self) -> Any:
        if not self._api_key:
            raise LinkAIError("LinkAI api-key is not configured", status=None)
        if self._client is not None:
            return self._client
        self._client = LinkAIClient(
            api_key=self._api_key,
            base_url=self._base_url,
            app_code=self._app_code,
            request_timeout=self._request_timeout,
            proxy=self._http_proxy,
            voice=self._voice,
        )
        return self._client

    def _ensure_dispatcher(self, bot: Any, message: Any = None) -> MediaDispatcher:
        # Voice messages (MsgType=34) need a media store for voice-out.
        # Lazily build it on first voice dispatch so plain text never
        # triggers media store construction.
        msg_type = _field(message, "MsgType", None) if message is not None else None
        if msg_type == 34:
            self._ensure_media_store()
        if self._dispatcher is None or self._dispatcher._bot is not bot:
            self._dispatcher = MediaDispatcher(
                bot=bot,
                linkai=self._ensure_client(),
                media_store=self._media_store,
                converter=self._mp3_to_silk,
            )
        else:
            # Keep the dispatcher's media store in sync.  This handles the
            # text-first-then-voice case where the dispatcher was created
            # with store=None and the store was lazily built later.
            self._dispatcher.set_media_store(self._media_store)
        return self._dispatcher

    # ------------------------------------------------------------------
    # Production media-store factory
    # ------------------------------------------------------------------

    def _build_media_store(self) -> Any:
        """Lazily construct a :class:`TemporaryMediaStore` from GeWe secrets.

        Reads ``/run/gewe/callback_key`` and ``/run/gewe/public_base_url``
        plus ``GEWE_MEDIA_*`` environment variables.  Returns ``None`` if
        secrets are missing (media/voice disabled, plain text unaffected).
        Never starts a server.
        """
        try:
            from pathlib import Path

            def _read_secret(name: str) -> str:
                return (Path("/run/gewe") / name).read_text().strip()

            callback_key = _read_secret("callback_key")
            public_base_url = _read_secret("public_base_url")
        except OSError:
            logger.info("LinkAI: GeWe media secrets not available; media/voice disabled")
            return None

        from deploy.gewe.media_store import TemporaryMediaStore

        root = os.environ.get("GEWE_MEDIA_ROOT", "/var/lib/gewe/media")
        ttl = float(os.environ.get("GEWE_MEDIA_TTL_SECONDS", "3600"))
        max_bytes = int(os.environ.get("GEWE_MEDIA_MAX_BYTES", str(16 * 1024 * 1024)))
        return TemporaryMediaStore(
            root=root,
            public_base_url=public_base_url,
            callback_key=callback_key,
            ttl_seconds=ttl,
            max_bytes=max_bytes,
        )

    def _ensure_media_store(self) -> Any:
        """Return the media store, lazily building it on first use.

        Successful construction is cached.  Failed construction (e.g.
        missing secrets) is NOT cached permanently: the next media request
        will retry, allowing transient secret unavailability to recover.
        """
        if self._media_store is not None:
            return self._media_store
        try:
            self._media_store = self._build_media_store()
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "LinkAI: failed to build media store err={}", exc.__class__.__name__
            )
            self._media_store = None
        return self._media_store

    # ------------------------------------------------------------------
    # Conversation keys
    # ------------------------------------------------------------------

    @staticmethod
    def _key_for(message: Any) -> str:
        sender = _field(message, "SenderWxid", "") or ""
        from_wxid = _field(message, "FromWxid", "") or ""
        is_group = bool(_field(message, "IsGroup", False))
        if is_group:
            return f"group:{from_wxid}:{sender}"
        return f"private:{sender}"

    # ------------------------------------------------------------------
    # Trigger helpers
    # ------------------------------------------------------------------

    def _strip_prefix(self, text: str) -> tuple[bool, str]:
        """Strip a leading trigger prefix.  Returns (was_prefixed, remainder)."""
        prefix = self._trigger_prefix
        if not prefix:
            return False, text
        if text.startswith(prefix):
            remainder = text[len(prefix):]
            # Require a separator (whitespace or end) so '/aix' is not a trigger.
            if remainder and not remainder[0].isspace():
                return False, text
            return True, remainder.lstrip()
        return False, text

    @staticmethod
    def _strip_at_mentions(text: str, bot_nickname: str = "") -> str:
        """Remove leading ``@name`` mention from ``text``.

        Strategy (in order):
        1. If ``bot_nickname`` is known, try exact ``@<nickname>`` removal
           (handles multi-word nicknames like ``@Some Bot Name``).
        2. Split once on U+2005 (four-per-em space), which WeChat uses as
           a mention separator.
        3. Conservative fallback: remove only the first ``@token`` (up to
           the first regular space).  Never over-consume query text.
        """
        if not text.startswith("@"):
            return text

        # --- Strategy 1: exact bot nickname removal ---
        if bot_nickname:
            prefix = "@" + bot_nickname
            if text.startswith(prefix):
                remainder = text[len(prefix):]
                # Require a boundary: end of string, or a recognized
                # whitespace/separator character.  This prevents
                # '@bothello' from being stripped as '@bot' + 'hello'.
                if not remainder or remainder[0] in (" ", " ", "\t", "\xa0"):
                    remainder = remainder.lstrip("  \t\xa0")
                    return remainder

        # --- Strategy 2: split once on U+2005 ---
        if " " in text:
            parts = text.split(" ", 1)
            # parts[0] is the @mention, parts[1] is the query.
            return parts[1].lstrip("  \t")

        # --- Strategy 3: conservative single-token fallback ---
        # Remove only @<first-token> (up to first regular space).
        space_idx = text.find(" ")
        if space_idx == -1:
            # No space at all: the entire text is just "@something".
            return ""
        return text[space_idx + 1:].lstrip()

    # ------------------------------------------------------------------
    # Reply helpers
    # ------------------------------------------------------------------

    async def _send_text(self, bot: Any, message: Any, text: str) -> None:
        """Send a plain text reply, @-ing the sender in groups."""
        if not text:
            return
        from_wxid = _field(message, "FromWxid", "") or ""
        sender = _field(message, "SenderWxid", "") or ""
        is_group = bool(_field(message, "IsGroup", False))
        try:
            if is_group:
                await bot.send_at_message(from_wxid, text, [sender])
            else:
                await bot.send_text_message(from_wxid, text)
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: text reply failed err={}", exc.__class__.__name__)

    async def _dispatch(self, bot: Any, message: Any, result: ChatResult) -> None:
        prepared = extract_reply(result)
        dispatcher = self._ensure_dispatcher(bot, message=message)
        await dispatcher.dispatch(message, prepared)

    # ------------------------------------------------------------------
    # Configuration error helper
    # ------------------------------------------------------------------

    def _config_error_message(self) -> str:
        return (
            "LinkAI 插件未正确配置：请在 plugins/LinkAI/config.toml 中设置 "
            "api-key 后重试。"
        )

    # ------------------------------------------------------------------
    # Text handler
    # ------------------------------------------------------------------

    @on_text_message(priority=50)
    async def handle_text_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True

        is_group = bool(_field(message, "IsGroup", False))
        raw = _field(message, "Content", "") or ""
        if not isinstance(raw, str):
            return True
        text = raw.strip()
        if not text:
            return True

        if is_group:
            prefixed, remainder = self._strip_prefix(text)
            if not prefixed:
                return True
            query = remainder
        else:
            # Private: optional /ai prefix.
            prefixed, remainder = self._strip_prefix(text)
            query = remainder if prefixed else text

        return await self._handle_triggered_text(bot, message, query)

    @on_at_message(priority=50)
    async def handle_at_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True
        # Only handle group @ messages.
        if not bool(_field(message, "IsGroup", False)):
            return True
        raw = _field(message, "Content", "") or ""
        if not isinstance(raw, str):
            return True
        text = raw.strip()
        if not text:
            return True

        # Strip @ mentions, then optional /ai prefix.
        bot_nickname = getattr(bot, "nickname", "") or ""
        cleaned = self._strip_at_mentions(text, bot_nickname=bot_nickname)
        prefixed, remainder = self._strip_prefix(cleaned)
        query = remainder if prefixed else cleaned
        return await self._handle_triggered_text(bot, message, query)

    # ------------------------------------------------------------------
    # Triggered text pipeline
    # ------------------------------------------------------------------

    async def _handle_triggered_text(self, bot: Any, message: Any, query: str) -> bool:
        key = self._key_for(message)
        lock = self._store.lock(key)
        async with lock:
            return await self._handle_triggered_text_locked(bot, message, query, key)

    async def _handle_triggered_text_locked(
        self, bot: Any, message: Any, query: str, key: str
    ) -> bool:
        # ----- commands -----
        if query == "重置对话":
            self._store.reset(key)
            await self._send_text(bot, message, "对话已重置。")
            return False

        if query == "退出对话":
            self._store.exit_document(key)
            await self._send_text(bot, message, "已退出文档对话。")
            return False

        if query == "开启对话":
            return await self._cmd_open_summary_chat(bot, message, key)

        # ----- empty query: operate on pending media -----
        if not query:
            return await self._handle_empty_query(bot, message, key)

        # ----- URL summary (private text that is exactly a URL) -----
        is_group = bool(_field(message, "IsGroup", False))
        if not is_group and _is_http_url(query):
            return await self._do_summarize_url(bot, message, key, query)

        # ----- pending-media aware queries -----
        # If the user asks about a pending image/voice/file/link, route to
        # the appropriate handler.  We detect this by checking whether any
        # pending media exists AND the query looks like a follow-up.
        pending_image = self._store.get_pending_media(key, _PENDING_IMAGE)
        pending_voice = self._store.get_pending_media(key, _PENDING_VOICE)
        pending_file = self._store.get_pending_media(key, _PENDING_FILE)
        pending_link = self._store.get_pending_media(key, _PENDING_LINK)

        # Voice follow-up: transcribe then chat.
        if pending_voice is not None and self._is_voice_followup(query):
            return await self._do_voice_chat(bot, message, key, pending_voice)

        # File follow-up.
        if pending_file is not None and self._is_file_followup(query):
            return await self._do_summarize_file(bot, message, key, pending_file)

        # Link follow-up.
        if pending_link is not None and self._is_link_followup(query):
            return await self._do_summarize_url(bot, message, key, pending_link)

        # Image follow-up (or any query with a pending image).
        if pending_image is not None:
            return await self._do_image_chat(
                bot, message, key, pending_image, query, consume_pending=True
            )

        # ----- plain chat -----
        return await self._do_plain_chat(bot, message, key, query)

    # ------------------------------------------------------------------
    # Follow-up detectors
    # ------------------------------------------------------------------

    @staticmethod
    def _is_voice_followup(query: str) -> bool:
        return "语音" in query or "voice" in query.lower()

    @staticmethod
    def _is_file_followup(query: str) -> bool:
        return "文件" in query or "file" in query.lower()

    @staticmethod
    def _is_link_followup(query: str) -> bool:
        return "链接" in query or "link" in query.lower() or "url" in query.lower()

    # ------------------------------------------------------------------
    # Empty query handling
    # ------------------------------------------------------------------

    async def _handle_empty_query(self, bot: Any, message: Any, key: str) -> bool:
        # Try pending media in priority order: voice > file > link > image.
        pending_voice = self._store.get_pending_media(key, _PENDING_VOICE)
        if pending_voice is not None:
            return await self._do_voice_chat(bot, message, key, pending_voice)

        pending_file = self._store.get_pending_media(key, _PENDING_FILE)
        if pending_file is not None:
            return await self._do_summarize_file(bot, message, key, pending_file)

        pending_link = self._store.get_pending_media(key, _PENDING_LINK)
        if pending_link is not None:
            return await self._do_summarize_url(bot, message, key, pending_link)

        pending_image = self._store.get_pending_media(key, _PENDING_IMAGE)
        if pending_image is not None:
            return await self._do_image_chat(
                bot, message, key, pending_image, self._default_image_prompt,
                consume_pending=True,
            )

        # Nothing pending: usage message.
        await self._send_text(
            bot, message,
            f"请输入问题，或发送 {self._trigger_prefix} <问题> 开始对话。",
        )
        return False

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    async def _cmd_open_summary_chat(self, bot: Any, message: Any, key: str) -> bool:
        summary_id = self._store.summary_id(key)
        if not summary_id:
            await self._send_text(bot, message, "尚未生成摘要，请先发送文件或链接。")
            return False
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False
        try:
            result = await client.open_summary_chat(summary_id)
        except LinkAIError as exc:
            logger.warning("LinkAI: open_summary_chat failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "开启对话失败，请稍后再试。")
            return False
        file_id = result.get("file_id")
        if not file_id:
            await self._send_text(bot, message, "开启对话失败：响应缺少 file_id。")
            return False
        self._store.open_document(key, file_id)
        questions = result.get("questions") or []
        reply = "已开启文档对话，可以直接提问。"
        if isinstance(questions, list) and questions:
            reply += "\n你可以试试：\n" + "\n".join(f"- {q}" for q in questions[:3])
        await self._send_text(bot, message, reply)
        return False

    # ------------------------------------------------------------------
    # Plain chat
    # ------------------------------------------------------------------

    async def _do_plain_chat(self, bot: Any, message: Any, key: str, query: str) -> bool:
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False

        file_id = self._store.file_id(key)
        request = self._store.request_messages(key, query)
        try:
            result = await client.chat(request, file_id=file_id)
        except LinkAIError as exc:
            logger.warning("LinkAI: chat failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "对话服务暂时不可用，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: chat unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "对话服务暂时不可用，请稍后再试。")
            return False

        try:
            await self._dispatch(bot, message, result)
        except MediaDispatchError as exc:
            logger.warning("LinkAI: dispatch failed err={}", _safe_exc_message(exc, self._api_key))
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: dispatch unexpected err={}", exc.__class__.__name__)
            return False

        # Only append history after successful dispatch.
        self._store.append_success(key, query, result.text or "")
        return False

    # ------------------------------------------------------------------
    # Image chat
    # ------------------------------------------------------------------

    async def _do_image_chat(
        self, bot: Any, message: Any, key: str, image_bytes: bytes, prompt: str,
        *, consume_pending: bool = False,
    ) -> bool:
        media_store = self._ensure_media_store()
        if media_store is None:
            await self._send_text(bot, message, "图片功能未配置（缺少 media store）。")
            return False
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False

        # Upload image to media store to get an HTTPS URL.
        content_type, ext = _detect_image_mime(image_bytes)
        try:
            record = await asyncio.to_thread(
                media_store.put,
                image_bytes,
                filename=f"image{ext}",
                content_type=content_type,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: image upload failed err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "图片上传失败，请稍后再试。")
            return False
        url = getattr(record, "url", "") or ""
        if not url or not _is_valid_https_url(url):
            await self._send_text(bot, message, "图片上传失败：未获取到有效的 HTTPS URL。")
            return False

        # Build multimodal request.
        file_id = self._store.file_id(key)
        request = self._store.request_messages(key, prompt)
        # Replace the last user message's content with multimodal list.
        multimodal = [
            {"type": "text", "text": prompt},
            {"type": "image_url", "image_url": {"url": url}},
        ]
        request[-1] = {"role": "user", "content": multimodal}

        try:
            result = await client.chat(request, file_id=file_id)
        except LinkAIError as exc:
            logger.warning("LinkAI: image chat failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "图片分析失败，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: image chat unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "图片分析失败，请稍后再试。")
            return False

        try:
            await self._dispatch(bot, message, result)
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: image dispatch err={}", exc.__class__.__name__)
            return False

        # Consume the pending image after successful follow-up so subsequent
        # unrelated questions do not attach it again.  On failure we retain
        # it for retry.
        if consume_pending:
            self._store.consume_pending_media(key, _PENDING_IMAGE)

        # History stores text-only representation.
        history_text = f"{prompt} [图片]"
        self._store.append_success(key, history_text, result.text or "")
        return False

    # ------------------------------------------------------------------
    # Voice chat
    # ------------------------------------------------------------------

    async def _do_voice_chat(
        self, bot: Any, message: Any, key: str, voice_bytes: bytes
    ) -> bool:
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False

        # Decode Silk -> WAV if needed.
        if _looks_like_wav(voice_bytes) or _looks_like_mp3(voice_bytes):
            wav_bytes = voice_bytes
            filename = "voice.wav" if _looks_like_wav(voice_bytes) else "voice.mp3"
        else:
            try:
                wav_bytes = await self._silk_decoder(voice_bytes)
            except Exception as exc:  # noqa: BLE001
                logger.warning("LinkAI: silk decode failed err={}", exc.__class__.__name__)
                await self._send_text(bot, message, "语音解码失败，请稍后再试。")
                return False
            filename = "voice.wav"

        if not wav_bytes:
            await self._send_text(bot, message, "语音解码失败：空数据。")
            return False

        try:
            transcript = await client.transcribe(wav_bytes, filename=filename)
        except LinkAIError as exc:
            logger.warning("LinkAI: transcribe failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "语音识别失败，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: transcribe unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "语音识别失败，请稍后再试。")
            return False

        transcript = (transcript or "").strip()
        if not transcript:
            await self._send_text(bot, message, "未能识别语音内容。")
            return False

        # Chat with the transcript.  Force voice-in/voice-out by ensuring
        # the message carries MsgType=34 when dispatched.
        file_id = self._store.file_id(key)
        request = self._store.request_messages(key, transcript)
        try:
            result = await client.chat(request, file_id=file_id)
        except LinkAIError as exc:
            logger.warning("LinkAI: voice chat failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "对话服务暂时不可用，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: voice chat unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "对话服务暂时不可用，请稍后再试。")
            return False

        # Dispatch with MsgType=34 so voice-in/voice-out holds even when the
        # trigger was a later text command.
        voice_message = _VoiceMessageProxy(message)
        try:
            await self._dispatch(bot, voice_message, result)
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: voice dispatch err={}", exc.__class__.__name__)
            return False

        # Consume the pending voice now that it has been processed.
        self._store.consume_pending_media(key, _PENDING_VOICE)
        self._store.append_success(key, transcript, result.text or "")
        return False

    # ------------------------------------------------------------------
    # File summary
    # ------------------------------------------------------------------

    async def _do_summarize_file(
        self, bot: Any, message: Any, key: str, payload: dict
    ) -> bool:
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False

        content = payload.get("content") or b""
        filename = payload.get("filename") or "file"
        if not content:
            await self._send_text(bot, message, "文件内容为空。")
            return False
        if len(content) > _MAX_FILE_BYTES:
            await self._send_text(bot, message, "文件过大，无法处理。")
            return False

        try:
            result = await client.summarize_file(content, filename)
        except LinkAIError as exc:
            logger.warning("LinkAI: summarize_file failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "文件总结失败，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: summarize_file unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "文件总结失败，请稍后再试。")
            return False

        summary = result.get("summary") or ""
        summary_id = result.get("summary_id") or ""
        if not summary_id:
            await self._send_text(bot, message, "文件总结失败：响应缺少 summary_id。")
            return False

        # Replace previous summary/document state cleanly.
        self._store.exit_document(key)
        self._store.set_summary(key, summary_id)
        self._store.consume_pending_media(key, _PENDING_FILE)

        reply = f"文件摘要：\n{summary}\n\n发送「开启对话」可针对此文件提问。"
        await self._send_text(bot, message, reply)
        return False

    # ------------------------------------------------------------------
    # URL summary
    # ------------------------------------------------------------------

    async def _do_summarize_url(
        self, bot: Any, message: Any, key: str, url: str
    ) -> bool:
        if not _is_http_url(url):
            await self._send_text(bot, message, "仅支持 HTTP(S) 链接。")
            return False
        try:
            client = self._ensure_client()
        except LinkAIError:
            await self._send_text(bot, message, self._config_error_message())
            return False
        try:
            result = await client.summarize_url(url)
        except LinkAIError as exc:
            logger.warning("LinkAI: summarize_url failed err={}", _safe_exc_message(exc, self._api_key))
            await self._send_text(bot, message, "链接总结失败，请稍后再试。")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("LinkAI: summarize_url unexpected err={}", exc.__class__.__name__)
            await self._send_text(bot, message, "链接总结失败，请稍后再试。")
            return False

        summary = result.get("summary") or ""
        summary_id = result.get("summary_id") or ""
        if not summary_id:
            await self._send_text(bot, message, "链接总结失败：响应缺少 summary_id。")
            return False

        # Replace previous summary/document state cleanly.
        self._store.exit_document(key)
        self._store.set_summary(key, summary_id)
        self._store.consume_pending_media(key, _PENDING_LINK)

        reply = f"链接摘要：\n{summary}\n\n发送「开启对话」可针对此链接提问。"
        await self._send_text(bot, message, reply)
        return False

    # ------------------------------------------------------------------
    # Image handler
    # ------------------------------------------------------------------

    @on_image_message(priority=50)
    async def handle_image_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True
        content = _field(message, "Content", None)
        image_bytes = _decode_image_payload(content)
        if image_bytes is None:
            logger.debug("LinkAI: 图片内容无法解析(Content非字节/base64)，跳过图片识别")
            return False
        if len(image_bytes) > _MAX_IMAGE_BYTES:
            await self._send_text(bot, message, "图片过大，无法处理。")
            return False

        key = self._key_for(message)
        is_group = bool(_field(message, "IsGroup", False))

        # ALL pending-media writes happen inside the per-key lock to avoid
        # races with follow-up consumption.  For private immediate processing
        # the cache+processing occur in one critical section.
        lock = self._store.lock(key)
        async with lock:
            # Cache the image for follow-up.
            self._store.set_pending_media(key, _PENDING_IMAGE, image_bytes, self._image_cache_seconds)

            if is_group:
                # Group: cache only, no API call.
                return False

            # Private: immediate analysis (already holding the lock).
            return await self._do_image_chat(
                bot, message, key, image_bytes, self._default_image_prompt
            )

    # ------------------------------------------------------------------
    # Voice handler
    # ------------------------------------------------------------------

    @on_voice_message(priority=50)
    async def handle_voice_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True
        content = _field(message, "Content", None)
        if content is None:
            await self._send_text(bot, message, "无法获取语音内容。")
            return False
        if isinstance(content, str):
            # XYBot may hand us base64 in some paths; try to decode.
            try:
                voice_bytes = base64.b64decode(content, validate=True)
            except (binascii.Error, ValueError):
                await self._send_text(bot, message, "无法解析语音内容。")
                return False
        elif isinstance(content, (bytes, bytearray, memoryview)):
            voice_bytes = bytes(content)
        else:
            await self._send_text(bot, message, "无法解析语音内容。")
            return False
        if not voice_bytes:
            await self._send_text(bot, message, "语音内容为空。")
            return False

        key = self._key_for(message)
        is_group = bool(_field(message, "IsGroup", False))

        # ALL pending-media writes happen inside the per-key lock.
        lock = self._store.lock(key)
        async with lock:
            if is_group:
                # Group: cache only.
                self._store.set_pending_media(key, _PENDING_VOICE, voice_bytes, _PENDING_TTL)
                return False

            # Private: immediate transcribe + chat (already holding the lock).
            return await self._do_voice_chat(bot, message, key, voice_bytes)

    # ------------------------------------------------------------------
    # File handler
    # ------------------------------------------------------------------

    @on_file_message(priority=50)
    async def handle_file_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True
        content = _field(message, "File", None)
        filename = _field(message, "Filename", "") or "file"
        if not content:
            await self._send_text(bot, message, "文件内容为空。")
            return False
        if isinstance(content, str):
            try:
                content = base64.b64decode(content, validate=True)
            except (binascii.Error, ValueError):
                await self._send_text(bot, message, "无法解析文件内容。")
                return False
        if not isinstance(content, (bytes, bytearray, memoryview)):
            await self._send_text(bot, message, "无法解析文件内容。")
            return False
        content = bytes(content)

        key = self._key_for(message)
        is_group = bool(_field(message, "IsGroup", False))
        payload = {"content": content, "filename": filename}

        # ALL pending-media writes happen inside the per-key lock.
        lock = self._store.lock(key)
        async with lock:
            if is_group:
                self._store.set_pending_media(key, _PENDING_FILE, payload, _PENDING_TTL)
                return False

            return await self._do_summarize_file(bot, message, key, payload)

    # ------------------------------------------------------------------
    # Article handler
    # ------------------------------------------------------------------

    @on_article_message(priority=50)
    async def handle_article_message(self, bot: Any, message: Any) -> bool:
        if not self.enable:
            return True
        raw = _field(message, "Content", "") or ""
        if not isinstance(raw, str):
            return True
        url = self._parse_article_url(raw)
        if url is None:
            # Malformed XML or missing URL: own the message but do nothing.
            return False
        if not _is_http_url(url):
            return False

        key = self._key_for(message)
        is_group = bool(_field(message, "IsGroup", False))

        # ALL pending-media writes happen inside the per-key lock.
        lock = self._store.lock(key)
        async with lock:
            if is_group:
                self._store.set_pending_media(key, _PENDING_LINK, url, _PENDING_TTL)
                return False

            return await self._do_summarize_url(bot, message, key, url)

    @staticmethod
    def _parse_article_url(xml_text: str) -> str | None:
        """Extract the URL from an appmsg type=5 XML payload."""
        if not xml_text:
            return None
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError:
            return None
        except Exception:  # noqa: BLE001
            return None
        appmsg = root.find("appmsg")
        if appmsg is None:
            return None
        url_el = appmsg.find("url")
        if url_el is None or not url_el.text:
            return None
        return url_el.text.strip()


# ---------------------------------------------------------------------------
# Voice message proxy
# ---------------------------------------------------------------------------


class _VoiceMessageProxy:
    """Wrap a message so ``MsgType`` reads as 34 for voice-in/voice-out.

    Used when a pending voice is triggered by a later text command: the
    original text message has ``MsgType=1`` but we still want the dispatcher
    to route the reply through the voice pipeline.

    Supports both dict and attribute-style inner messages.
    """

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        if name == "MsgType":
            return 34
        return _field(self._inner, name)

    def get(self, name: str, default: Any = None) -> Any:
        """Dict-style access so ``_field(proxy, ...)`` also works."""
        if name == "MsgType":
            return 34
        return _field(self._inner, name, default)


__all__ = ["LinkAI"]
