"""Tests for plugins.LinkAI.media.

Covers:
- Markdown/URL extraction into structured attachments.
- Group/private text routing with safe chunking.
- Per-attachment dispatch and fallback behaviour.
- Voice-in/voice-out pipeline with injectable conversion.
"""

from __future__ import annotations

import asyncio
import unittest
from dataclasses import dataclass, field
from typing import Any

from plugins.LinkAI.client import ChatResult
from plugins.LinkAI.media import (
    Attachment,
    MediaDispatchError,
    MediaDispatcher,
    PreparedReply,
    extract_reply,
    mp3_to_silk,
)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


@dataclass
class FakeMessage:
    FromWxid: str = "wxid_chat"
    SenderWxid: str = "wxid_sender"
    IsGroup: bool = False
    MsgType: int = 1


class FakeBot:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple, dict]] = []
        self.fail_next: dict[str, int] = {}

    def _record(self, name: str, *args, **kwargs):
        self.calls.append((name, args, kwargs))
        remaining = self.fail_next.get(name, 0)
        if remaining > 0:
            self.fail_next[name] = remaining - 1
            raise RuntimeError(f"fake failure in {name}")
        return {"ok": True}

    async def send_text_message(self, wxid, content, at=""):
        return self._record("text", wxid, content, at=at)

    async def send_at_message(self, wxid, content, at):
        return self._record("at", wxid, content, at=at)

    async def send_image_message(self, wxid, image):
        return self._record("image", wxid, image)

    async def send_file_message(self, wxid, file_url, file_name):
        return self._record("file", wxid, file_url, file_name)

    async def send_voice_message(self, wxid, voice_url, voice_duration):
        return self._record("voice", wxid, voice_url, voice_duration)

    async def send_link_message(self, wxid, url, title="", description="", thumb_url=""):
        return self._record(
            "link", wxid, url, title=title, description=description, thumb_url=thumb_url
        )

    def calls_named(self, name: str) -> list[tuple[str, tuple, dict]]:
        return [c for c in self.calls if c[0] == name]


class FakeLinkAIClient:
    def __init__(self, audio: bytes = b"MP3BYTES") -> None:
        self.audio = audio
        self.synthesize_calls: list[str] = []
        self.fail = False

    async def synthesize(self, text: str) -> bytes:
        self.synthesize_calls.append(text)
        if self.fail:
            raise RuntimeError("tts failed")
        return self.audio


@dataclass
class FakeMediaRecord:
    url: str
    filename: str = "voice.silk"
    content_type: str = "audio/silk"


class FakeMediaStore:
    def __init__(self, url: str = "https://cdn.example/media/voice") -> None:
        self.url = url
        self.put_calls: list[dict[str, Any]] = []
        self.fail = False

    def put(self, data: bytes, *, filename: str, content_type: str) -> FakeMediaRecord:
        if self.fail:
            raise RuntimeError("store failed")
        self.put_calls.append(
            {"data": data, "filename": filename, "content_type": content_type}
        )
        return FakeMediaRecord(url=self.url, filename=filename, content_type=content_type)


async def fake_converter(data: bytes) -> tuple[bytes, int]:
    return (b"SILK:" + data, 1234)


# ---------------------------------------------------------------------------
# extract_reply / parser tests
# ---------------------------------------------------------------------------


class ExtractReplyTests(unittest.TestCase):
    def test_plain_text_only(self):
        result = ChatResult(text="hello world")
        reply = extract_reply(result)
        self.assertEqual(reply.text, "hello world")
        self.assertEqual(reply.attachments, ())

    def test_image_urls_included_even_with_empty_text(self):
        result = ChatResult(text="", image_urls=["https://x/img.png"])
        reply = extract_reply(result)
        self.assertEqual(reply.text, "")
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(reply.attachments[0].kind, "image")
        self.assertEqual(reply.attachments[0].url, "https://x/img.png")

    def test_markdown_image_extracted(self):
        result = ChatResult(text="before ![alt](https://x/pic.jpg) after")
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        att = reply.attachments[0]
        self.assertEqual(att.kind, "image")
        self.assertEqual(att.url, "https://x/pic.jpg")
        # Markdown removed from text.
        self.assertNotIn("![alt]", reply.text)
        self.assertNotIn("https://x/pic.jpg", reply.text)
        # Surrounding prose preserved.
        self.assertIn("before", reply.text)
        self.assertIn("after", reply.text)

    def test_markdown_link_becomes_link_attachment(self):
        result = ChatResult(text="see [docs](https://example.com/page)")
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        att = reply.attachments[0]
        self.assertEqual(att.kind, "link")
        self.assertEqual(att.url, "https://example.com/page")
        self.assertEqual(att.title, "docs")

    def test_markdown_document_link_becomes_file(self):
        result = ChatResult(text="[report](https://x/report.pdf)")
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(reply.attachments[0].kind, "file")
        self.assertEqual(reply.attachments[0].url, "https://x/report.pdf")

    def test_markdown_archive_link_becomes_file(self):
        for ext in (".zip", ".tar", ".gz", ".rar", ".7z"):
            result = ChatResult(text=f"[a](https://x/f{ext})")
            reply = extract_reply(result)
            self.assertEqual(reply.attachments[0].kind, "file", ext)

    def test_markdown_audio_link_becomes_file(self):
        for ext in (".mp3", ".wav", ".m4a", ".ogg", ".flac"):
            result = ChatResult(text=f"[a](https://x/f{ext})")
            reply = extract_reply(result)
            self.assertEqual(reply.attachments[0].kind, "file", ext)

    def test_plain_url_stays_in_text(self):
        result = ChatResult(text="visit https://example.com/page for more")
        reply = extract_reply(result)
        self.assertEqual(reply.attachments, ())
        self.assertIn("https://example.com/page", reply.text)

    def test_dedup_image_urls(self):
        result = ChatResult(
            text="",
            image_urls=["https://x/a.png", "https://x/a.png", "https://x/b.png"],
        )
        reply = extract_reply(result)
        urls = [a.url for a in reply.attachments]
        self.assertEqual(urls, ["https://x/a.png", "https://x/b.png"])

    def test_dedup_markdown_image_against_image_urls(self):
        result = ChatResult(
            text="![p](https://x/a.png)",
            image_urls=["https://x/a.png"],
        )
        reply = extract_reply(result)
        urls = [a.url for a in reply.attachments]
        self.assertEqual(urls, ["https://x/a.png"])

    def test_unsafe_scheme_ignored(self):
        result = ChatResult(text="[x](javascript:alert(1)) ![y](file:///etc/passwd)")
        reply = extract_reply(result)
        self.assertEqual(reply.attachments, ())

    def test_malformed_markdown_ignored(self):
        # Unclosed bracket / paren should not crash or produce attachments.
        result = ChatResult(text="[broken](https://x ![broken](https://y")
        reply = extract_reply(result)
        # No crash, no attachment from malformed input.
        self.assertIsInstance(reply, PreparedReply)

    def test_mixed_content(self):
        result = ChatResult(
            text="Hi ![img](https://x/pic.png) and [doc](https://x/doc.pdf) and [page](https://x/page)",
            image_urls=["https://x/extra.png"],
        )
        reply = extract_reply(result)
        kinds = sorted(a.kind for a in reply.attachments)
        self.assertEqual(kinds, ["file", "image", "image", "link"])

    def test_empty_text_no_attachments(self):
        result = ChatResult(text="")
        reply = extract_reply(result)
        self.assertEqual(reply.text, "")
        self.assertEqual(reply.attachments, ())

    def test_filename_sanitized(self):
        result = ChatResult(text="[x](https://x/" + "a" * 200 + ".pdf)")
        reply = extract_reply(result)
        self.assertEqual(reply.attachments[0].kind, "file")
        self.assertLessEqual(len(reply.attachments[0].name), 128)

    # C1: nested clickable thumbnail [![alt](thumb)](page)
    def test_nested_clickable_thumbnail_produces_image_and_link(self):
        result = ChatResult(
            text="[![alt](https://x/thumb.png)](https://x/page)"
        )
        reply = extract_reply(result)
        kinds = sorted(a.kind for a in reply.attachments)
        self.assertEqual(kinds, ["image", "link"])
        urls = {a.kind: a.url for a in reply.attachments}
        self.assertEqual(urls["image"], "https://x/thumb.png")
        self.assertEqual(urls["link"], "https://x/page")
        # No broken markdown left in text.
        self.assertNotIn("[", reply.text)
        self.assertNotIn("](", reply.text)
        self.assertNotIn("https://x/thumb.png", reply.text)
        self.assertNotIn("https://x/page", reply.text)

    def test_nested_clickable_thumbnail_with_surrounding_prose(self):
        result = ChatResult(
            text="before [![alt](https://x/t.png)](https://x/p) after"
        )
        reply = extract_reply(result)
        self.assertIn("before", reply.text)
        self.assertIn("after", reply.text)
        self.assertNotIn("[", reply.text)

    # C2: balanced parens in URL
    def test_url_with_balanced_parens_preserved(self):
        result = ChatResult(
            text="[wiki](https://en.wikipedia.org/wiki/Foo_(bar))"
        )
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(
            reply.attachments[0].url,
            "https://en.wikipedia.org/wiki/Foo_(bar)",
        )
        # No trailing ')' left in text.
        self.assertNotIn(")", reply.text)

    def test_url_with_nested_balanced_parens(self):
        result = ChatResult(
            text="[w](https://x/wiki/A_(b_(c)))"
        )
        reply = extract_reply(result)
        self.assertEqual(
            reply.attachments[0].url, "https://x/wiki/A_(b_(c))"
        )

    # I1: optional markdown link titles
    def test_link_with_double_quoted_title(self):
        result = ChatResult(
            text='[doc](https://x/doc.pdf "My Doc")'
        )
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(reply.attachments[0].kind, "file")
        self.assertEqual(reply.attachments[0].url, "https://x/doc.pdf")

    def test_link_with_single_quoted_title(self):
        result = ChatResult(
            text="[page](https://x/page 'Title')"
        )
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(reply.attachments[0].kind, "link")
        self.assertEqual(reply.attachments[0].url, "https://x/page")

    def test_image_with_title(self):
        result = ChatResult(
            text='![alt](https://x/pic.png "Caption")'
        )
        reply = extract_reply(result)
        self.assertEqual(len(reply.attachments), 1)
        self.assertEqual(reply.attachments[0].kind, "image")
        self.assertEqual(reply.attachments[0].url, "https://x/pic.png")


class ImmutabilityTests(unittest.TestCase):
    def test_prepared_reply_is_frozen(self):
        reply = PreparedReply(text="hi", attachments=[])
        with self.assertRaises(Exception):
            reply.text = "changed"  # type: ignore[misc]

    def test_prepared_reply_attachments_field_is_frozen(self):
        reply = PreparedReply(text="hi", attachments=[])
        with self.assertRaises(Exception):
            reply.attachments = ()  # type: ignore[misc]

    def test_prepared_reply_attachments_collection_immutable(self):
        reply = PreparedReply(
            text="hi",
            attachments=[Attachment(kind="image", url="https://x/a.png")],
        )
        # attachments must be an immutable sequence (tuple).
        self.assertIsInstance(reply.attachments, tuple)
        with self.assertRaises(Exception):
            reply.attachments[0] = Attachment(kind="image", url="https://x/b.png")  # type: ignore[index]

    def test_attachment_is_frozen(self):
        att = Attachment(kind="image", url="https://x/a.png")
        with self.assertRaises(Exception):
            att.url = "https://x/b.png"  # type: ignore[misc]

    def test_extract_reply_returns_immutable_attachments(self):
        result = ChatResult(text="![a](https://x/a.png)")
        reply = extract_reply(result)
        self.assertIsInstance(reply.attachments, tuple)

    def test_constructor_accepts_list_and_coerces_to_tuple(self):
        reply = PreparedReply(
            text="hi",
            attachments=[Attachment(kind="image", url="https://x/a.png")],
        )
        self.assertIsInstance(reply.attachments, tuple)
        self.assertEqual(len(reply.attachments), 1)


# ---------------------------------------------------------------------------
# Dispatcher tests
# ---------------------------------------------------------------------------


class DispatcherTextTests(unittest.IsolatedAsyncioTestCase):
    async def test_private_text(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer")
        reply = PreparedReply(text="hello", attachments=[])
        await d.dispatch(msg, reply)
        texts = bot.calls_named("text")
        self.assertEqual(len(texts), 1)
        self.assertEqual(texts[0][1][0], "wxid_peer")
        self.assertEqual(texts[0][1][1], "hello")
        self.assertEqual(bot.calls_named("at"), [])

    async def test_group_text_uses_at(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=True, FromWxid="wxid_room", SenderWxid="wxid_sender")
        reply = PreparedReply(text="hello", attachments=[])
        await d.dispatch(msg, reply)
        ats = bot.calls_named("at")
        self.assertEqual(len(ats), 1)
        self.assertEqual(ats[0][1][0], "wxid_room")
        self.assertEqual(ats[0][2]["at"], ["wxid_sender"])

    async def test_empty_prepared_reply_noop(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage()
        reply = PreparedReply(text="", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls, [])

    async def test_long_text_chunked(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient(), text_chunk_size=50)
        msg = FakeMessage(IsGroup=False)
        long_text = "a" * 120
        reply = PreparedReply(text=long_text, attachments=[])
        await d.dispatch(msg, reply)
        texts = bot.calls_named("text")
        self.assertGreater(len(texts), 1)
        # Reassemble.
        joined = "".join(c[1][1] for c in texts)
        self.assertEqual(joined, long_text)

    async def test_chunk_does_not_split_url(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient(), text_chunk_size=20)
        msg = FakeMessage(IsGroup=False)
        url = "https://example.com/" + "a" * 30
        text = "see " + url + " end"
        reply = PreparedReply(text=text, attachments=[])
        await d.dispatch(msg, reply)
        texts = bot.calls_named("text")
        # URL must appear intact in exactly one chunk.
        containing = [c for c in texts if url in c[1][1]]
        self.assertEqual(len(containing), 1)


class DispatcherAttachmentTests(unittest.IsolatedAsyncioTestCase):
    async def test_image_route(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer")
        reply = PreparedReply(
            text="",
            attachments=[Attachment(kind="image", url="https://x/img.png")],
        )
        await d.dispatch(msg, reply)
        imgs = bot.calls_named("image")
        self.assertEqual(len(imgs), 1)
        self.assertEqual(imgs[0][1], ("wxid_peer", "https://x/img.png"))

    async def test_file_route(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer")
        reply = PreparedReply(
            text="",
            attachments=[Attachment(kind="file", url="https://x/doc.pdf", name="doc.pdf")],
        )
        await d.dispatch(msg, reply)
        files = bot.calls_named("file")
        self.assertEqual(len(files), 1)
        self.assertEqual(files[0][1], ("wxid_peer", "https://x/doc.pdf", "doc.pdf"))

    async def test_link_route(self):
        bot = FakeBot()
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer")
        reply = PreparedReply(
            text="",
            attachments=[
                Attachment(
                    kind="link",
                    url="https://x/page",
                    title="T",
                    description="D",
                    thumb_url="https://x/thumb.png",
                )
            ],
        )
        await d.dispatch(msg, reply)
        links = bot.calls_named("link")
        self.assertEqual(len(links), 1)
        args, kwargs = links[0][1], links[0][2]
        self.assertEqual(args, ("wxid_peer", "https://x/page"))
        self.assertEqual(kwargs["title"], "T")
        self.assertEqual(kwargs["description"], "D")
        self.assertEqual(kwargs["thumb_url"], "https://x/thumb.png")

    async def test_failed_image_still_sends_file_with_fallback(self):
        bot = FakeBot()
        bot.fail_next["image"] = 1
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer")
        reply = PreparedReply(
            text="",
            attachments=[
                Attachment(kind="image", url="https://x/img.png"),
                Attachment(kind="file", url="https://x/doc.pdf", name="doc.pdf"),
            ],
        )
        await d.dispatch(msg, reply)
        # File still sent.
        files = bot.calls_named("file")
        self.assertEqual(len(files), 1)
        # Fallback text containing image URL was sent.
        texts = bot.calls_named("text")
        self.assertTrue(any("https://x/img.png" in c[1][1] for c in texts))

    async def test_all_attachments_fail_raises(self):
        bot = FakeBot()
        bot.fail_next["image"] = 5
        # Make text fallback also fail.
        bot.fail_next["text"] = 100
        d = MediaDispatcher(bot=bot, linkai=FakeLinkAIClient())
        msg = FakeMessage(IsGroup=False)
        reply = PreparedReply(
            text="",
            attachments=[Attachment(kind="image", url="https://x/img.png")],
        )
        with self.assertRaises(MediaDispatchError):
            await d.dispatch(msg, reply)


class DispatcherVoiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_voice_success(self):
        bot = FakeBot()
        store = FakeMediaStore(url="https://cdn.example/voice1")
        client = FakeLinkAIClient(audio=b"MP3")
        d = MediaDispatcher(
            bot=bot,
            linkai=client,
            media_store=store,
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hello voice", attachments=[])
        await d.dispatch(msg, reply)
        # synthesize called once with text
        self.assertEqual(client.synthesize_calls, ["hello voice"])
        # store.put called with silk bytes
        self.assertEqual(len(store.put_calls), 1)
        put = store.put_calls[0]
        self.assertEqual(put["data"], b"SILK:MP3")
        self.assertTrue(put["filename"].endswith(".silk"))
        # voice sent
        voices = bot.calls_named("voice")
        self.assertEqual(len(voices), 1)
        self.assertEqual(voices[0][1], ("wxid_peer", "https://cdn.example/voice1", 1234))
        # No duplicate full text sent
        self.assertEqual(bot.calls_named("text"), [])

    async def test_voice_store_put_runs_in_thread(self):
        """I2: synchronous store.put must not run on the event loop thread."""
        import threading

        loop_thread = threading.get_ident()
        put_threads: list[int] = []

        class ThreadTrackingStore(FakeMediaStore):
            def put(self, data, *, filename, content_type):
                put_threads.append(threading.get_ident())
                return super().put(data, filename=filename, content_type=content_type)

        bot = FakeBot()
        store = ThreadTrackingStore(url="https://cdn.example/voice1")
        d = MediaDispatcher(
            bot=bot,
            linkai=FakeLinkAIClient(audio=b"MP3"),
            media_store=store,
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(len(put_threads), 1)
        self.assertNotEqual(
            put_threads[0], loop_thread,
            "store.put must run in a worker thread, not the event loop",
        )
        # Voice still sent successfully.
        self.assertEqual(len(bot.calls_named("voice")), 1)

    async def test_voice_store_put_thread_failure_falls_back(self):
        """I2: errors raised inside the threaded put still fall back to text."""
        bot = FakeBot()
        store = FakeMediaStore()
        store.fail = True
        d = MediaDispatcher(
            bot=bot,
            linkai=FakeLinkAIClient(audio=b"MP3"),
            media_store=store,
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls_named("voice"), [])
        self.assertEqual(len(bot.calls_named("text")), 1)

    async def test_voice_synthesis_failure_falls_back_to_text(self):
        bot = FakeBot()
        client = FakeLinkAIClient()
        client.fail = True
        d = MediaDispatcher(
            bot=bot, linkai=client, media_store=FakeMediaStore(), converter=fake_converter
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls_named("voice"), [])
        texts = bot.calls_named("text")
        self.assertEqual(len(texts), 1)
        self.assertEqual(texts[0][1][1], "hi")

    async def test_voice_conversion_failure_falls_back_to_text(self):
        bot = FakeBot()

        async def bad_converter(data):
            raise RuntimeError("convert failed")

        d = MediaDispatcher(
            bot=bot,
            linkai=FakeLinkAIClient(),
            media_store=FakeMediaStore(),
            converter=bad_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls_named("voice"), [])
        self.assertEqual(len(bot.calls_named("text")), 1)

    async def test_voice_store_failure_falls_back_to_text(self):
        bot = FakeBot()
        store = FakeMediaStore()
        store.fail = True
        d = MediaDispatcher(
            bot=bot, linkai=FakeLinkAIClient(), media_store=store, converter=fake_converter
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls_named("voice"), [])
        self.assertEqual(len(bot.calls_named("text")), 1)

    async def test_voice_send_failure_falls_back_to_text(self):
        bot = FakeBot()
        bot.fail_next["voice"] = 1
        d = MediaDispatcher(
            bot=bot,
            linkai=FakeLinkAIClient(),
            media_store=FakeMediaStore(),
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        # Voice attempted, then text fallback sent.
        self.assertEqual(len(bot.calls_named("voice")), 1)
        self.assertEqual(len(bot.calls_named("text")), 1)

    async def test_voice_no_media_store_falls_back_to_text(self):
        bot = FakeBot()
        d = MediaDispatcher(
            bot=bot, linkai=FakeLinkAIClient(), media_store=None, converter=fake_converter
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(text="hi", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(bot.calls_named("voice"), [])
        self.assertEqual(len(bot.calls_named("text")), 1)

    async def test_voice_attachments_still_sent(self):
        bot = FakeBot()
        d = MediaDispatcher(
            bot=bot,
            linkai=FakeLinkAIClient(),
            media_store=FakeMediaStore(),
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, FromWxid="wxid_peer", MsgType=34)
        reply = PreparedReply(
            text="hi",
            attachments=[Attachment(kind="image", url="https://x/img.png")],
        )
        await d.dispatch(msg, reply)
        self.assertEqual(len(bot.calls_named("voice")), 1)
        self.assertEqual(len(bot.calls_named("image")), 1)

    async def test_voice_empty_text_skips_synthesis(self):
        bot = FakeBot()
        client = FakeLinkAIClient()
        d = MediaDispatcher(
            bot=bot,
            linkai=client,
            media_store=FakeMediaStore(),
            converter=fake_converter,
        )
        msg = FakeMessage(IsGroup=False, MsgType=34)
        reply = PreparedReply(text="", attachments=[])
        await d.dispatch(msg, reply)
        self.assertEqual(client.synthesize_calls, [])
        self.assertEqual(bot.calls_named("voice"), [])

    async def test_tts_input_bounded(self):
        bot = FakeBot()
        client = FakeLinkAIClient()
        d = MediaDispatcher(
            bot=bot,
            linkai=client,
            media_store=FakeMediaStore(),
            converter=fake_converter,
            tts_max_chars=10,
        )
        msg = FakeMessage(IsGroup=False, MsgType=34)
        reply = PreparedReply(text="x" * 100, attachments=[])
        await d.dispatch(msg, reply)
        # synthesize called with bounded text
        for call in client.synthesize_calls:
            self.assertLessEqual(len(call), 10)


class Mp3ToSilkTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_input_rejected(self):
        with self.assertRaises(Exception):
            await mp3_to_silk(b"")


if __name__ == "__main__":
    unittest.main()
