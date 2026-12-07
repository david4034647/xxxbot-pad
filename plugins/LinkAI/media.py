"""Multimodal reply dispatch for the LinkAI plugin.

Turns a :class:`plugins.LinkAI.client.ChatResult` into a structured
:class:`PreparedReply` (text + attachments) and dispatches it through a
GeWe-style bot.  Voice-in/voice-out is supported via an injectable
``mp3_to_silk`` converter so tests never require FFmpeg or a live API.

No API keys or signed URLs are ever logged; only safe metadata.
"""

from __future__ import annotations

import asyncio
import io
import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

from loguru import logger

from plugins.LinkAI.client import ChatResult


# ---------------------------------------------------------------------------
# Message field access helper
# ---------------------------------------------------------------------------


def _field(message: Any, name: str, default: Any = None) -> Any:
    """Read a field from a message that may be a dict or an object.

    XYBot ``EventManager.emit`` passes ``copy.deepcopy(message)`` where
    ``message`` is a plain ``dict``.  Legacy test doubles use attribute
    access.  This helper supports both shapes so the dispatcher works
    regardless of the caller.
    """
    if isinstance(message, dict):
        return message.get(name, default)
    return getattr(message, name, default)


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Attachment:
    """A single outbound attachment extracted from a chat reply."""

    kind: str  # 'image' | 'file' | 'link'
    url: str
    name: str = ""
    title: str = ""
    description: str = ""
    thumb_url: str = ""


@dataclass(frozen=True)
class PreparedReply:
    """Text plus zero or more attachments to deliver to the user.

    Immutable.  The constructor accepts any iterable for ``attachments``
    (including a list) and coerces it to a tuple so callers cannot mutate
    the collection after construction.
    """

    text: str
    attachments: tuple[Attachment, ...] = ()

    def __post_init__(self) -> None:
        # Coerce list/iterable to tuple for immutability.
        if not isinstance(self.attachments, tuple):
            object.__setattr__(self, "attachments", tuple(self.attachments or ()))


# ---------------------------------------------------------------------------
# Markdown / URL extraction
# ---------------------------------------------------------------------------


# Conservative bound on a single Markdown destination (URL + optional title).
# Prevents pathological inputs from causing unbounded scanning.
_MAX_DESTINATION = 2000
_MAX_LABEL = 200


def _scan_link_destination(text: str, start: int) -> tuple[str, int] | None:
    """Scan a Markdown link destination starting at ``text[start] == '('``.

    Returns ``(url, end_index)`` where ``end_index`` is the index just past
    the closing ``)``.  Handles balanced parentheses inside the URL and an
    optional title in single or double quotes.  Returns ``None`` on malformed
    input or if the destination exceeds ``_MAX_DESTINATION`` characters.
    """
    if start >= len(text) or text[start] != "(":
        return None
    i = start + 1
    n = len(text)
    depth = 1
    closed = False
    url_chars: list[str] = []
    # Scan URL portion (up to whitespace at depth 1, or closing paren).
    while i < n and depth > 0:
        ch = text[i]
        if ch == "(":
            depth += 1
            url_chars.append(ch)
            i += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                i += 1
                closed = True
                break
            url_chars.append(ch)
            i += 1
        elif ch in " \t\n" and depth == 1:
            # Possible title follows.
            break
        else:
            url_chars.append(ch)
            i += 1
        if len(url_chars) > _MAX_DESTINATION:
            return None
    url = "".join(url_chars).strip()
    if closed:
        return (url, i)
    # Skip whitespace.
    while i < n and text[i] in " \t\n":
        i += 1
    # Optional title.
    if i < n and text[i] in "\"'":
        quote = text[i]
        i += 1
        title_chars: list[str] = []
        while i < n and text[i] != quote:
            title_chars.append(text[i])
            i += 1
            if len(title_chars) > _MAX_DESTINATION:
                return None
        if i >= n:
            return None  # unterminated title
        i += 1  # skip closing quote
        while i < n and text[i] in " \t\n":
            i += 1
    if i < n and text[i] == ")":
        i += 1
        return (url, i)
    return None


def _find_markdown_constructs(text: str) -> list[tuple[int, int, str, str, str, bool]]:
    """Find Markdown images/links in ``text``.

    Returns a list of ``(start, end, label, url, kind_hint, is_image)`` tuples
    where ``kind_hint`` is the raw label text.  Handles nested clickable
    thumbnails of the form ``[![alt](thumb)](page)`` by returning both the
    inner image and the outer link.
    """
    results: list[tuple[int, int, str, str, str, bool]] = []
    i = 0
    n = len(text)
    while i < n:
        # Nested clickable thumbnail: [![alt](thumb)](page)
        if text.startswith("[![", i):
            inner = _find_single_image(text, i + 1)
            if inner is not None:
                img_start, img_end, img_label, img_url = inner
                if img_end < n and text[img_end] == "]" and img_end + 1 < n and text[img_end + 1] == "(":
                    dest = _scan_link_destination(text, img_end + 1)
                    if dest is not None:
                        outer_url, outer_end = dest
                        # Emit inner image.
                        results.append((img_start, img_end, img_label, img_url, img_label, True))
                        # Emit outer link spanning the whole construct.
                        results.append((i, outer_end, img_label, outer_url, img_label, False))
                        i = outer_end
                        continue
        # Standalone image: ![alt](url)
        if text.startswith("![", i):
            single = _find_single_image(text, i)
            if single is not None:
                results.append((*single, single[2], True))
                i = single[1]
                continue
        # Standalone link: [label](url)
        if text[i] == "[" and not text.startswith("[![", i):
            # Find closing ']'.
            close = text.find("]", i + 1, i + 1 + _MAX_LABEL + 1)
            if close != -1 and close + 1 < n and text[close + 1] == "(":
                label = text[i + 1 : close]
                # Skip if label contains '[' or '!' (likely nested/malformed).
                if "[" not in label and "\n" not in label:
                    dest = _scan_link_destination(text, close + 1)
                    if dest is not None:
                        url, end = dest
                        results.append((i, end, label, url, label, False))
                        i = end
                        continue
        i += 1
    return results


def _find_single_image(text: str, start: int) -> tuple[int, int, str, str] | None:
    """Find a single ``![alt](url)`` starting at ``start`` (which points at '!')."""
    n = len(text)
    if start >= n or text[start] != "!":
        return None
    if start + 1 >= n or text[start + 1] != "[":
        return None
    close = text.find("]", start + 2, start + 2 + _MAX_LABEL + 1)
    if close == -1:
        return None
    if close + 1 >= n or text[close + 1] != "(":
        return None
    label = text[start + 2 : close]
    if "[" in label or "\n" in label:
        return None
    dest = _scan_link_destination(text, close + 1)
    if dest is None:
        return None
    url, end = dest
    return (start, end, label, url)

# Extensions we treat as downloadable files (documents / archives / audio).
_FILE_EXTENSIONS = {
    # documents
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".txt", ".md", ".csv", ".json",
    # archives
    ".zip", ".tar", ".gz", ".tgz", ".bz2", ".xz", ".rar", ".7z",
    # audio
    ".mp3", ".wav", ".m4a", ".ogg", ".flac", ".aac", ".opus",
}

_IMAGE_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".svg",
}


def _is_safe_http_url(url: str) -> bool:
    if not isinstance(url, str):
        return False
    lowered = url.lower()
    return lowered.startswith("http://") or lowered.startswith("https://")


def _url_extension(url: str) -> str:
    """Return the lowercase extension of the URL path, ignoring query/fragment."""
    # Strip query/fragment.
    for sep in ("?", "#"):
        idx = url.find(sep)
        if idx != -1:
            url = url[:idx]
    # Take the last path segment.
    last_slash = url.rfind("/")
    segment = url[last_slash + 1 :] if last_slash != -1 else url
    dot = segment.rfind(".")
    if dot == -1:
        return ""
    return segment[dot:].lower()


def _sanitize_filename(name: str, *, max_len: int = 128) -> str:
    """Reduce ``name`` to a safe ASCII download filename."""
    if not name:
        return "file"
    normalized = unicodedata.normalize("NFKD", name)
    ascii_name = normalized.encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"[\s/\\]+", "_", ascii_name)
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "", cleaned)
    cleaned = cleaned.lstrip(".")
    if not cleaned:
        cleaned = "file"
    if len(cleaned) > max_len:
        stem, dot, ext = cleaned.rpartition(".")
        if dot and len(ext) <= 8:
            cleaned = stem[: max_len - len(ext) - 1] + "." + ext
        else:
            cleaned = cleaned[:max_len]
    return cleaned


def _filename_from_url(url: str, fallback_ext: str = "") -> str:
    """Derive a download filename from a URL path, sanitized."""
    for sep in ("?", "#"):
        idx = url.find(sep)
        if idx != -1:
            url = url[:idx]
    last_slash = url.rfind("/")
    segment = url[last_slash + 1 :] if last_slash != -1 else url
    if not segment:
        segment = "file" + (fallback_ext or "")
    return _sanitize_filename(segment)


def _classify_url(url: str) -> str:
    """Return 'image', 'file', or 'link' for a URL based on its extension."""
    ext = _url_extension(url)
    if ext in _IMAGE_EXTENSIONS:
        return "image"
    if ext in _FILE_EXTENSIONS:
        return "file"
    return "link"


def extract_reply(result: ChatResult) -> PreparedReply:
    """Convert a :class:`ChatResult` into a :class:`PreparedReply`.

    Markdown images and ``image_urls`` become image attachments (deduped).
    Markdown links with recognized file extensions become file attachments.
    Other Markdown links become link attachments.  Plain URLs in prose are
    left alone.  Unsafe/non-HTTP schemes and malformed Markdown are ignored.

    Supports nested clickable thumbnails ``[![alt](thumb)](page)`` which
    produce both an image and a link attachment, balanced parentheses in
    URLs, and optional Markdown link titles.
    """
    text = result.text or ""
    seen_urls: set[str] = set()
    attachments: list[Attachment] = []

    constructs = _find_markdown_constructs(text)

    # Build the cleaned text by replacing constructs with their label (or
    # empty string for images).  Process from end to start so indices stay
    # valid.  Skip constructs strictly contained within another construct's
    # span (e.g. the inner image of a nested clickable thumbnail) so the
    # outer replacement is not corrupted.
    cleaned = text
    spans = [(c[0], c[1]) for c in constructs]

    def _is_inner(idx: int) -> bool:
        s, e = spans[idx]
        for j, (os, oe) in enumerate(spans):
            if j != idx and os <= s and e <= oe and (os, oe) != (s, e):
                return True
        return False

    indexed = list(enumerate(constructs))
    for idx, (start, end, label, url, _hint, is_image) in sorted(
        indexed, key=lambda p: p[1][0], reverse=True
    ):
        if _is_inner(idx):
            continue
        if not _is_safe_http_url(url):
            # Leave the original text alone for unsafe schemes.
            continue
        if is_image:
            replacement = ""
        else:
            # For links, keep the label as readable prose.
            replacement = label
        cleaned = cleaned[:start] + replacement + cleaned[end:]

    # Now collect attachments in original order.
    for start, end, label, url, _hint, is_image in constructs:
        if not _is_safe_http_url(url):
            continue
        if is_image:
            if url not in seen_urls:
                seen_urls.add(url)
                attachments.append(
                    Attachment(
                        kind="image",
                        url=url,
                        name=_filename_from_url(url, ".png"),
                    )
                )
            continue
        kind = _classify_url(url)
        if kind == "image":
            if url not in seen_urls:
                seen_urls.add(url)
                attachments.append(
                    Attachment(
                        kind="image",
                        url=url,
                        name=_filename_from_url(url, ".png"),
                    )
                )
        elif kind == "file":
            if url not in seen_urls:
                seen_urls.add(url)
                attachments.append(
                    Attachment(
                        kind="file",
                        url=url,
                        name=_filename_from_url(url),
                        title=label,
                    )
                )
        else:
            if url not in seen_urls:
                seen_urls.add(url)
                attachments.append(
                    Attachment(kind="link", url=url, title=label)
                )

    # image_urls from the API.
    for url in result.image_urls or []:
        if not isinstance(url, str):
            continue
        if not _is_safe_http_url(url):
            continue
        if url in seen_urls:
            continue
        seen_urls.add(url)
        attachments.append(
            Attachment(
                kind="image",
                url=url,
                name=_filename_from_url(url, ".png"),
            )
        )

    # Tidy up whitespace left by removed markdown.
    cleaned_text = re.sub(r"[ \t]+\n", "\n", cleaned)
    cleaned_text = re.sub(r"\n{3,}", "\n\n", cleaned_text)
    cleaned_text = re.sub(r"[ \t]{2,}", " ", cleaned_text)
    cleaned_text = cleaned_text.strip()

    return PreparedReply(text=cleaned_text, attachments=attachments)


# ---------------------------------------------------------------------------
# Text chunking
# ---------------------------------------------------------------------------


_URL_TOKEN_RE = re.compile(r"https?://[^\s]+")


def _chunk_text(text: str, max_size: int) -> list[str]:
    """Split ``text`` into chunks of at most ``max_size`` characters.

    Tries to break on whitespace and avoids splitting HTTP(S) URLs across
    chunks.  A URL longer than ``max_size`` is emitted as its own oversized
    chunk rather than being split.
    """
    if max_size <= 0:
        raise ValueError("max_size must be positive")
    if len(text) <= max_size:
        return [text] if text else []

    chunks: list[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        remaining = text[pos:]
        if len(remaining) <= max_size:
            chunks.append(remaining)
            break
        window = remaining[:max_size]
        # If a URL starts inside the window and extends beyond it, push the
        # whole URL into the next chunk by breaking before it.
        url_match = None
        for m in _URL_TOKEN_RE.finditer(remaining):
            if m.start() >= max_size:
                break
            if m.end() > max_size:
                url_match = m
                break
        if url_match is not None and url_match.start() > 0:
            # Break just before the URL.
            cut = url_match.start()
            chunk = remaining[:cut].rstrip()
            if chunk:
                chunks.append(chunk)
                pos += cut
                # Skip whitespace we stripped.
                while pos < n and text[pos] in " \t":
                    pos += 1
                continue
            # URL starts at position 0 of remaining: emit it whole.
        if url_match is not None and url_match.start() == 0:
            chunks.append(remaining[: url_match.end()])
            pos += url_match.end()
            continue
        # Default: break on last whitespace within the window.
        break_at = -1
        for i in range(len(window) - 1, 0, -1):
            if window[i] in " \t\n":
                break_at = i
                break
        if break_at == -1:
            # No whitespace: hard cut.
            chunks.append(window)
            pos += max_size
        else:
            chunks.append(remaining[:break_at])
            pos += break_at + 1
    # Drop empties.
    return [c for c in chunks if c]


# ---------------------------------------------------------------------------
# mp3 -> silk conversion
# ---------------------------------------------------------------------------


# Silk-supported sample rates (matching WechatAPI/Client/message.py).
_SUPPORTED_SAMPLE_RATES = (8000, 12000, 16000, 24000)


def _closest_supported_rate(rate: int) -> int:
    return min(_SUPPORTED_SAMPLE_RATES, key=lambda r: abs(r - rate))


def _decode_and_convert_sync(mp3_bytes: bytes) -> tuple[bytes, int]:
    """Blocking portion of mp3->silk conversion.  Run in a thread."""
    import pysilk
    from pydub import AudioSegment

    audio = AudioSegment.from_file(io.BytesIO(mp3_bytes), format="mp3")
    if audio.channels != 1:
        audio = audio.set_channels(1)
    if audio.sample_width != 2:
        audio = audio.set_sample_width(2)
    if audio.frame_rate not in _SUPPORTED_SAMPLE_RATES:
        audio = audio.set_frame_rate(_closest_supported_rate(audio.frame_rate))
    duration_ms = int(len(audio))
    if duration_ms <= 0:
        raise ValueError("decoded audio has non-positive duration")
    if not audio.raw_data:
        raise ValueError("decoded audio has no samples")
    # pysilk.async_encode is awaitable; we need to run it from sync context.
    silk_bytes = asyncio.run(
        pysilk.async_encode(audio.raw_data, sample_rate=audio.frame_rate)
    )
    return silk_bytes, duration_ms


async def mp3_to_silk(data: bytes) -> tuple[bytes, int]:
    """Convert MP3 bytes to (silk_bytes, duration_ms).

    Decoding runs in a thread so the event loop is not blocked.  Raises on
    empty input or audio that decodes to zero duration.
    """
    if not data:
        raise ValueError("mp3_to_silk: empty input")
    return await asyncio.to_thread(_decode_and_convert_sync, data)


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------


Converter = Callable[[bytes], Awaitable[tuple[bytes, int]]]


class MediaDispatchError(Exception):
    """Raised when every send attempt for a dispatch fails."""


class MediaDispatcher:
    """Routes a :class:`PreparedReply` through a GeWe-style bot."""

    def __init__(
        self,
        *,
        bot: Any,
        linkai: Any,
        media_store: Any = None,
        converter: Optional[Converter] = None,
        text_chunk_size: int = 1500,
        tts_max_chars: int = 600,
    ) -> None:
        self._bot = bot
        self._linkai = linkai
        self._store = media_store
        self._converter = converter if converter is not None else mp3_to_silk
        self._text_chunk_size = int(text_chunk_size)
        self._tts_max_chars = int(tts_max_chars)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def set_media_store(self, media_store: Any) -> None:
        """Update the media store used for voice-out and attachments.

        Called by the plugin when a lazily-constructed store becomes
        available after the dispatcher was first created (e.g. text-first
        then voice).
        """
        self._store = media_store

    async def dispatch(self, message: Any, prepared: PreparedReply) -> None:
        """Send ``prepared`` to the chat identified by ``message``."""
        from_wxid = _field(message, "FromWxid", "") or ""
        sender_wxid = _field(message, "SenderWxid", "") or ""
        is_group = bool(_field(message, "IsGroup", False))
        msg_type = _field(message, "MsgType", None)

        text = prepared.text or ""
        attachments = list(prepared.attachments or [])

        if not text and not attachments:
            return

        is_voice_in = msg_type == 34
        voice_sent = False
        text_sent = False
        errors: list[str] = []

        # 1. Voice path (voice-in -> voice-out).
        if is_voice_in and text:
            voice_sent = await self._try_send_voice(
                from_wxid=from_wxid,
                text=text,
                errors=errors,
            )

        # 2. Text path (skip if voice already delivered the full text).
        if text and not voice_sent:
            text_sent = await self._send_text(
                from_wxid=from_wxid,
                sender_wxid=sender_wxid,
                is_group=is_group,
                text=text,
                errors=errors,
            )

        # 3. Attachments.
        for att in attachments:
            try:
                await self._send_attachment(
                    from_wxid=from_wxid,
                    sender_wxid=sender_wxid,
                    is_group=is_group,
                    attachment=att,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "LinkAI media: attachment send failed kind={} err={}",
                    att.kind,
                    exc.__class__.__name__,
                )
                errors.append(f"{att.kind}: {exc.__class__.__name__}")
                # Fallback: send URL as text.
                fallback_ok = await self._send_text(
                    from_wxid=from_wxid,
                    sender_wxid=sender_wxid,
                    is_group=is_group,
                    text=att.url,
                    errors=errors,
                )
                if not fallback_ok:
                    errors.append("fallback: failed")

        # 4. Aggregate failure detection.
        attempted_text = bool(text)
        attempted_attachments = len(attachments)
        any_attempt = attempted_text or attempted_attachments > 0

        # If nothing succeeded and we tried something, raise.  A successful
        # fallback text send counts as delivery for that attachment.
        if any_attempt and errors and not (voice_sent or text_sent):
            fallback_failures = sum(
                1 for e in errors if e.startswith("fallback:")
            )
            text_failed = attempted_text and not text_sent and not voice_sent
            attachments_all_failed = (
                attempted_attachments > 0
                and fallback_failures >= attempted_attachments
            )
            if (text_failed or not attempted_text) and (
                attempted_attachments == 0 or attachments_all_failed
            ):
                raise MediaDispatchError(
                    "LinkAI media: all sends failed (" + "; ".join(errors) + ")"
                )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _send_text(
        self,
        *,
        from_wxid: str,
        sender_wxid: str,
        is_group: bool,
        text: str,
        errors: list[str],
    ) -> bool:
        if not text or not text.strip():
            return False
        chunks = _chunk_text(text, self._text_chunk_size)
        sent_any = False
        for chunk in chunks:
            if not chunk.strip():
                continue
            try:
                if is_group:
                    await self._bot.send_at_message(
                        from_wxid, chunk, [sender_wxid]
                    )
                else:
                    await self._bot.send_text_message(from_wxid, chunk)
                sent_any = True
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "LinkAI media: text send failed err={}",
                    exc.__class__.__name__,
                )
                errors.append(f"text: {exc.__class__.__name__}")
        return sent_any

    async def _send_attachment(
        self,
        *,
        from_wxid: str,
        sender_wxid: str,
        is_group: bool,
        attachment: Attachment,
    ) -> None:
        kind = attachment.kind
        if kind == "image":
            await self._bot.send_image_message(from_wxid, attachment.url)
            return
        if kind == "file":
            name = attachment.name or _filename_from_url(attachment.url)
            await self._bot.send_file_message(from_wxid, attachment.url, name)
            return
        if kind == "link":
            await self._bot.send_link_message(
                from_wxid,
                attachment.url,
                title=attachment.title or "",
                description=attachment.description or "",
                thumb_url=attachment.thumb_url or "",
            )
            return
        raise ValueError(f"unknown attachment kind: {kind!r}")

    async def _try_send_voice(
        self,
        *,
        from_wxid: str,
        text: str,
        errors: list[str],
    ) -> bool:
        """Try the voice pipeline.  Returns True on success."""
        if self._store is None:
            logger.warning(
                "LinkAI media: voice requested but no media store configured"
            )
            errors.append("voice: no media store")
            return False
        # Bound TTS input.
        bounded = text[: self._tts_max_chars]
        try:
            mp3 = await self._linkai.synthesize(bounded)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "LinkAI media: tts synthesize failed err={}",
                exc.__class__.__name__,
            )
            errors.append(f"tts: {exc.__class__.__name__}")
            return False
        if not mp3:
            errors.append("tts: empty audio")
            return False
        try:
            silk_bytes, duration_ms = await self._converter(mp3)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "LinkAI media: mp3->silk conversion failed err={}",
                exc.__class__.__name__,
            )
            errors.append(f"convert: {exc.__class__.__name__}")
            return False
        if not silk_bytes or duration_ms <= 0:
            errors.append("convert: empty silk or non-positive duration")
            return False
        try:
            record = await asyncio.to_thread(
                self._store.put,
                silk_bytes,
                filename="voice.silk",
                content_type="audio/silk",
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "LinkAI media: media store put failed err={}",
                exc.__class__.__name__,
            )
            errors.append(f"store: {exc.__class__.__name__}")
            return False
        voice_url = getattr(record, "url", "") or ""
        if not voice_url:
            errors.append("store: empty url")
            return False
        try:
            await self._bot.send_voice_message(
                from_wxid, voice_url, int(duration_ms)
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "LinkAI media: voice send failed err={}",
                exc.__class__.__name__,
            )
            errors.append(f"voice: {exc.__class__.__name__}")
            return False
        return True


__all__ = [
    "Attachment",
    "PreparedReply",
    "MediaDispatcher",
    "MediaDispatchError",
    "extract_reply",
    "mp3_to_silk",
]
