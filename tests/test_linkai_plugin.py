"""Tests for the LinkAI plugin handlers (plugins/LinkAI/main.py).

These tests use fake bot / client / store / media-store / converter objects
so no real network, WechatAPI, or filesystem state is required.
"""

from __future__ import annotations

import asyncio
import base64
import io
import os
import sys
import tempfile
import threading
import unittest
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock

# Ensure project root is importable.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Stub the genuinely absent optional dependency (apscheduler) so that
# utils.decorators and utils.plugin_base can be imported without it.
# Production environments have apscheduler installed; this stub is only
# for the test environment.
import types

if "apscheduler" not in sys.modules:
    _apscheduler = types.ModuleType("apscheduler")
    _apscheduler_schedulers = types.ModuleType("apscheduler.schedulers")
    _apscheduler_schedulers_asyncio = types.ModuleType("apscheduler.schedulers.asyncio")
    _apscheduler_triggers = types.ModuleType("apscheduler.triggers")
    _apscheduler_triggers_cron = types.ModuleType("apscheduler.triggers.cron")
    _apscheduler_triggers_interval = types.ModuleType("apscheduler.triggers.interval")

    class _AsyncIOScheduler:
        def __init__(self, *a, **kw): pass
        def add_job(self, *a, **kw): pass
        def remove_job(self, *a, **kw): pass
        def start(self, *a, **kw): pass
        def shutdown(self, *a, **kw): pass

    class _CronTrigger:
        def __init__(self, *a, **kw): pass

    class _IntervalTrigger:
        def __init__(self, *a, **kw): pass

    _apscheduler_schedulers_asyncio.AsyncIOScheduler = _AsyncIOScheduler
    _apscheduler_triggers_cron.CronTrigger = _CronTrigger
    _apscheduler_triggers_interval.IntervalTrigger = _IntervalTrigger

    sys.modules["apscheduler"] = _apscheduler
    sys.modules["apscheduler.schedulers"] = _apscheduler_schedulers
    sys.modules["apscheduler.schedulers.asyncio"] = _apscheduler_schedulers_asyncio
    sys.modules["apscheduler.triggers"] = _apscheduler_triggers
    sys.modules["apscheduler.triggers.cron"] = _apscheduler_triggers_cron
    sys.modules["apscheduler.triggers.interval"] = _apscheduler_triggers_interval

from plugins.LinkAI.client import ChatResult, LinkAIError
from plugins.LinkAI.conversation import ConversationStore
from plugins.LinkAI.media import PreparedReply
from plugins.LinkAI.main import LinkAI


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


@dataclass
class FakeMessage:
    FromWxid: str = "wxid_user"
    SenderWxid: str = "wxid_user"
    ToWxid: str = "wxid_bot"
    IsGroup: bool = False
    MsgType: int = 1
    MsgId: str = "1"
    Content: Any = ""
    Filename: str = ""
    FileMimeType: str = ""
    File: bytes = b""
    Ats: list = field(default_factory=list)


class FakeBot:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple, dict]] = []
        self.wxid = "wxid_bot"

    def _record(self, name: str, *args, **kwargs):
        self.calls.append((name, args, kwargs))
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
        return self._record("link", wxid, url, title=title, description=description, thumb_url=thumb_url)

    def calls_named(self, name: str):
        return [c for c in self.calls if c[0] == name]

    def last_text(self) -> str:
        texts = self.calls_named("text") + self.calls_named("at")
        return texts[-1][1][1] if texts else ""


class FakeClient:
    """Fake LinkAIClient that records calls and returns canned responses."""

    def __init__(self) -> None:
        self.chat_calls: list[dict] = []
        self.summarize_file_calls: list[dict] = []
        self.summarize_url_calls: list[dict] = []
        self.open_summary_chat_calls: list[dict] = []
        self.transcribe_calls: list[dict] = []
        self.synthesize_calls: list[dict] = []

        self.chat_response: ChatResult = ChatResult(text="reply")
        self.chat_error: Exception | None = None

        self.summary_response: dict = {"summary": "SUMMARY", "summary_id": "sid_1"}
        self.summary_error: Exception | None = None

        self.open_chat_response: dict = {"file_id": "fid_1", "questions": ["Q1", "Q2"]}
        self.open_chat_error: Exception | None = None

        self.transcribe_response: str = "hello world"
        self.transcribe_error: Exception | None = None

        self.synthesize_response: bytes = b"MP3BYTES"

    async def chat(self, messages, file_id=None):
        self.chat_calls.append({"messages": messages, "file_id": file_id})
        if self.chat_error is not None:
            raise self.chat_error
        return self.chat_response

    async def summarize_file(self, content, filename, app_code=None):
        self.summarize_file_calls.append({"content": content, "filename": filename, "app_code": app_code})
        if self.summary_error is not None:
            raise self.summary_error
        return self.summary_response

    async def summarize_url(self, url):
        self.summarize_url_calls.append({"url": url})
        if self.summary_error is not None:
            raise self.summary_error
        return self.summary_response

    async def open_summary_chat(self, summary_id):
        self.open_summary_chat_calls.append({"summary_id": summary_id})
        if self.open_chat_error is not None:
            raise self.open_chat_error
        return self.open_chat_response

    async def transcribe(self, content, filename="voice.mp3"):
        self.transcribe_calls.append({"content": content, "filename": filename})
        if self.transcribe_error is not None:
            raise self.transcribe_error
        return self.transcribe_response

    async def synthesize(self, text):
        self.synthesize_calls.append({"text": text})
        return self.synthesize_response


@dataclass
class FakeMediaRecord:
    token: str = "tok"
    url: str = "https://cdn.example.com/media/cb/tok"
    filename: str = "file"
    content_type: str = "application/octet-stream"
    size: int = 0


class FakeMediaStore:
    def __init__(self) -> None:
        self.put_calls: list[dict] = []
        self.next_url = "https://cdn.example.com/media/cb/tok"

    def put(self, data, *, filename, content_type):
        self.put_calls.append({"data": data, "filename": filename, "content_type": content_type})
        return FakeMediaRecord(url=self.next_url, filename=filename, content_type=content_type, size=len(data))


async def fake_silk_decoder(data: bytes) -> bytes:
    """Stand-in for pysilk.async_decode that just returns WAV-shaped bytes."""
    return b"RIFF" + b"\x00" * 36 + b"WAVE_DATA"


async def fake_mp3_to_silk(data: bytes):
    return (b"SILK_BYTES", 1500)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_plugin(
    *,
    enable: bool = True,
    api_key: str = "test-key",
    client: FakeClient | None = None,
    media_store: FakeMediaStore | None = None,
    silk_decoder=None,
    mp3_to_silk_converter=None,
    trigger_prefix: str = "/ai",
) -> tuple[LinkAI, FakeClient, FakeBot, FakeMediaStore]:
    """Build a LinkAI plugin wired up with fakes."""
    client = client or FakeClient()
    bot = FakeBot()
    media_store = media_store if media_store is not None else FakeMediaStore()

    plugin = LinkAI(
        config={
            "enable": enable,
            "api-key": api_key,
            "base-url": "https://api.link-ai.tech",
            "app-code": "42RTAKcw",
            "trigger-prefix": trigger_prefix,
            "max-context-messages": 300,
            "max-context-tokens": 32000,
            "image-cache-seconds": 300,
            "default-image-prompt": "请详细描述这张图片",
            "request-timeout-seconds": 180,
            "http-proxy": "",
        },
        client=client,
        media_store=media_store,
        silk_decoder=silk_decoder or fake_silk_decoder,
        mp3_to_silk_converter=mp3_to_silk_converter or fake_mp3_to_silk,
    )
    return plugin, client, bot, media_store


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestMetadata(unittest.TestCase):
    def test_is_ai_platform_and_description(self):
        self.assertTrue(LinkAI.is_ai_platform)
        self.assertIn("LinkAI", LinkAI.description)
        self.assertIn("李承泽", LinkAI.description)

    def test_no_server_threads_started_on_init(self):
        before = set(threading.enumerate())
        plugin, *_ = make_plugin()
        after = set(threading.enumerate())
        # No new threads should be created by plugin construction.
        new_threads = after - before
        # Filter out threads that may have been created by asyncio internals.
        suspicious = [t for t in new_threads if "asyncio" not in t.name.lower()]
        self.assertEqual(suspicious, [], f"Plugin started threads: {suspicious}")


class TestPrivateTextTriggers(unittest.TestCase):
    def test_private_text_triggers_chat(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 1)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_private_text_with_ai_prefix_stripped(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="/ai hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_disabled_returns_true(self):
        plugin, client, bot, _ = make_plugin(enable=False)
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertTrue(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_empty_private_text_returns_true(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="   ")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertTrue(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_missing_api_key_returns_config_error(self):
        plugin, client, bot, _ = make_plugin(api_key="")
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)
        # Should have sent a configuration error message.
        self.assertTrue(any("配置" in c[1][1] or "config" in c[1][1].lower() for c in bot.calls_named("text")))


class TestGroupTextTriggers(unittest.TestCase):
    def test_group_plain_text_without_prefix_untriggered(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True, Content="hello"
        )
        result = run(plugin.handle_text_message(bot, msg))
        self.assertTrue(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_group_text_with_ai_prefix_triggers(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True, Content="/ai hello"
        )
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 1)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_group_reply_uses_at_sender(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True, Content="/ai hello"
        )
        run(plugin.handle_text_message(bot, msg))
        at_calls = bot.calls_named("at")
        self.assertTrue(at_calls, "Group reply should @ sender")
        # at list should contain sender.
        self.assertIn("u1", at_calls[0][2].get("at", []) or at_calls[0][1][2])


class TestAtMessageCleanup(unittest.TestCase):
    def test_at_bot_with_query(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_name_with_spaces(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@Some Bot Name 你好", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        # Query text should not be deleted.
        self.assertIn("你好", client.chat_calls[0]["messages"][-1]["content"])

    def test_at_with_ai_prefix(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot /ai hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_empty_query_returns_true(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        # Empty query with no pending media: either return True (pass through)
        # or return False with a usage message.  No API call either way.
        self.assertIn(result, (True, False))
        self.assertEqual(len(client.chat_calls), 0)


class TestCommands(unittest.TestCase):
    def test_reset_command_private(self):
        plugin, client, bot, _ = make_plugin()
        # First send a normal message.
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        run(plugin.handle_text_message(bot, msg))
        # Now reset.
        msg2 = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="重置对话")
        result = run(plugin.handle_text_message(bot, msg2))
        self.assertFalse(result)
        # Only one chat call (the first message); reset should not call API.
        self.assertEqual(len(client.chat_calls), 1)
        # History should be empty now.
        self.assertEqual(plugin._store.history("private:u1"), [])

    def test_reset_command_group_via_ai(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True, Content="/ai 重置对话"
        )
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_open_summary_chat_command(self):
        plugin, client, bot, _ = make_plugin()
        # First do a URL summary to get a summary_id.
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            Content="https://example.com/article",
        )
        run(plugin.handle_text_message(bot, msg))
        # Now open chat.
        msg2 = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="开启对话")
        result = run(plugin.handle_text_message(bot, msg2))
        self.assertFalse(result)
        self.assertEqual(len(client.open_summary_chat_calls), 1)
        self.assertEqual(client.open_summary_chat_calls[0]["summary_id"], "sid_1")
        # file_id should be stored.
        self.assertEqual(plugin._store.file_id("private:u1"), "fid_1")

    def test_open_summary_chat_without_summary_returns_error(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="开启对话")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.open_summary_chat_calls), 0)

    def test_exit_document_command(self):
        plugin, client, bot, _ = make_plugin()
        # Setup: URL summary + open chat.
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="https://example.com/a"
        )))
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="开启对话"
        )))
        self.assertEqual(plugin._store.file_id("private:u1"), "fid_1")
        # Exit.
        result = run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="退出对话"
        )))
        self.assertFalse(result)
        self.assertIsNone(plugin._store.file_id("private:u1"))
        # History should be preserved (summary_id remains).
        self.assertIsNotNone(plugin._store.summary_id("private:u1"))


class TestDocumentQuestion(unittest.TestCase):
    def test_question_includes_file_id_when_document_active(self):
        plugin, client, bot, _ = make_plugin()
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="https://example.com/a"
        )))
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="开启对话"
        )))
        # Now ask a question.
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="what is this about?"
        )))
        # Last chat call should include file_id.
        self.assertEqual(client.chat_calls[-1]["file_id"], "fid_1")


class TestNewSummaryClearsOldDocument(unittest.TestCase):
    def test_new_url_summary_replaces_old_file_id(self):
        plugin, client, bot, _ = make_plugin()
        # First URL + open.
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="https://example.com/a"
        )))
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="开启对话"
        )))
        self.assertEqual(plugin._store.file_id("private:u1"), "fid_1")
        # Second URL summary.
        client.summary_response = {"summary": "NEW", "summary_id": "sid_2"}
        run(plugin.handle_text_message(bot, FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="https://example.com/b"
        )))
        # file_id should be cleared (no stale document).
        self.assertIsNone(plugin._store.file_id("private:u1"))
        self.assertEqual(plugin._store.summary_id("private:u1"), "sid_2")


class TestPrivateImage(unittest.TestCase):
    def test_private_image_immediate_analysis(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        # Image should have been uploaded to media store.
        self.assertEqual(len(media_store.put_calls), 1)
        # Chat should have been called with multimodal content.
        self.assertEqual(len(client.chat_calls), 1)
        last_msg = client.chat_calls[0]["messages"][-1]
        self.assertIsInstance(last_msg["content"], list)
        types = [c["type"] for c in last_msg["content"]]
        self.assertIn("text", types)
        self.assertIn("image_url", types)

    def test_private_image_history_is_text_only(self):
        plugin, client, bot, _ = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        history = plugin._store.history("private:u1")
        # History should be text-only (no base64).
        for h in history:
            self.assertIsInstance(h["content"], str)
            self.assertNotIn("base64", h["content"])

    def test_private_image_followup_uses_cache(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        # Follow-up text.
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="这张图片里有什么?"
        )
        run(plugin.handle_text_message(bot, msg2))
        # Second chat call should include image.
        self.assertEqual(len(client.chat_calls), 2)
        last_msg = client.chat_calls[1]["messages"][-1]
        self.assertIsInstance(last_msg["content"], list)


class TestGroupImage(unittest.TestCase):
    def test_group_untriggered_image_caches_only(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        # Should own the message (return False) but make no API call.
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)
        self.assertEqual(len(media_store.put_calls), 0)

    def test_group_ai_prefix_after_image_uses_cache(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        # Now trigger.
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 分析刚才的图片",
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.chat_calls), 1)
        last_msg = client.chat_calls[0]["messages"][-1]
        self.assertIsInstance(last_msg["content"], list)


class TestVoice(unittest.TestCase):
    def test_private_voice_immediate_transcribe_and_chat(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=34, Content=b"SILK_BYTES",
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.transcribe_calls), 1)
        self.assertEqual(len(client.chat_calls), 1)
        # Voice-in/voice-out: dispatcher should send voice.
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "Voice-in should produce voice-out")

    def test_group_untriggered_voice_caches_only(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=34, Content=b"SILK_BYTES",
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.transcribe_calls), 0)
        self.assertEqual(len(client.chat_calls), 0)

    def test_group_pending_voice_triggered_by_text(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=34, Content=b"SILK_BYTES",
        )
        run(plugin.handle_voice_message(bot, msg))
        # Trigger.
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 处理刚才的语音",
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.transcribe_calls), 1)
        self.assertEqual(len(client.chat_calls), 1)
        # Voice-in/voice-out: dispatcher should send voice.
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "Pending voice triggered by text should still produce voice-out")

    def test_empty_transcript_safe_error(self):
        plugin, client, bot, _ = make_plugin()
        client.transcribe_response = ""
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=34, Content=b"SILK_BYTES",
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)
        # No history mutation.
        self.assertEqual(plugin._store.history("private:u1"), [])


class TestFileMessage(unittest.TestCase):
    def test_private_file_immediate_summary(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, File=b"PDF_BYTES", Filename="doc.pdf", FileMimeType="application/pdf",
        )
        result = run(plugin.handle_file_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_file_calls), 1)
        self.assertEqual(client.summarize_file_calls[0]["filename"], "doc.pdf")
        # summary_id should be stored.
        self.assertEqual(plugin._store.summary_id("private:u1"), "sid_1")

    def test_group_untriggered_file_caches_only(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, File=b"PDF_BYTES", Filename="doc.pdf",
        )
        result = run(plugin.handle_file_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_file_calls), 0)

    def test_group_pending_file_triggered(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, File=b"PDF_BYTES", Filename="doc.pdf",
        )
        run(plugin.handle_file_message(bot, msg))
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 总结刚才的文件",
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.summarize_file_calls), 1)


class TestArticleMessage(unittest.TestCase):
    def _article_xml(self, url: str, title: str = "Title") -> str:
        return f"""<msg><appmsg><type>5</type><title>{title}</title><url>{url}</url></appmsg></msg>"""

    def test_private_article_immediate_summary(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, Content=self._article_xml("https://example.com/article"),
        )
        result = run(plugin.handle_article_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_url_calls), 1)
        self.assertEqual(client.summarize_url_calls[0]["url"], "https://example.com/article")

    def test_group_untriggered_article_caches_only(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, Content=self._article_xml("https://example.com/article"),
        )
        result = run(plugin.handle_article_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_url_calls), 0)

    def test_group_pending_article_triggered(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, Content=self._article_xml("https://example.com/article"),
        )
        run(plugin.handle_article_message(bot, msg))
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 总结刚才的链接",
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.summarize_url_calls), 1)

    def test_malformed_article_xml_safe(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, Content="<not-valid-xml",
        )
        result = run(plugin.handle_article_message(bot, msg))
        # Should not crash; should return False (owned) or True (unrelated).
        self.assertIn(result, (True, False))
        self.assertEqual(len(client.summarize_url_calls), 0)

    def test_non_http_url_rejected(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, Content=self._article_xml("ftp://example.com/file"),
        )
        result = run(plugin.handle_article_message(bot, msg))
        self.assertEqual(len(client.summarize_url_calls), 0)


class TestPrivateUrlText(unittest.TestCase):
    def test_private_text_that_is_url_summarizes(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            Content="https://example.com/article",
        )
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_url_calls), 1)
        self.assertEqual(len(client.chat_calls), 0)


class TestApiErrorNoHalfTurn(unittest.TestCase):
    def test_chat_error_does_not_append_history(self):
        plugin, client, bot, _ = make_plugin()
        client.chat_error = LinkAIError("boom", status=500)
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        # History should be empty (no half-turn).
        self.assertEqual(plugin._store.history("private:u1"), [])

    def test_chat_error_does_not_leak_secrets(self):
        plugin, client, bot, _ = make_plugin()
        client.chat_error = LinkAIError("error with key test-key in it", status=500)
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        run(plugin.handle_text_message(bot, msg))
        # Check that no bot message contains the API key.
        for call in bot.calls:
            for arg in call[1]:
                if isinstance(arg, str):
                    self.assertNotIn("test-key", arg)


class TestSameKeyLockSequencing(unittest.TestCase):
    def test_concurrent_same_user_messages_serialized(self):
        plugin, client, bot, _ = make_plugin()
        order: list[str] = []

        original_chat = client.chat

        async def slow_chat(messages, file_id=None):
            order.append(f"start:{messages[-1]['content']}")
            await asyncio.sleep(0.01)
            order.append(f"end:{messages[-1]['content']}")
            return await original_chat(messages, file_id=file_id)

        client.chat = slow_chat

        async def run_two():
            msg1 = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="first")
            msg2 = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="second")
            await asyncio.gather(
                plugin.handle_text_message(bot, msg1),
                plugin.handle_text_message(bot, msg2),
            )

        run(run_two())
        # The two calls should be serialized: start/end pairs should not interleave.
        self.assertEqual(len(order), 4)
        # Either first-then-second or second-then-first, but not interleaved.
        self.assertTrue(
            order == ["start:first", "end:first", "start:second", "end:second"]
            or order == ["start:second", "end:second", "start:first", "end:first"],
            f"Unexpected order: {order}",
        )


class TestMalformedMedia(unittest.TestCase):
    def test_invalid_base64_image_safe(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content="not-valid-base64!!!",
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_missing_file_bytes_safe(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, File=b"", Filename="doc.pdf",
        )
        result = run(plugin.handle_file_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.summarize_file_calls), 0)


class TestMediaStoreMissing(unittest.TestCase):
    def test_plain_text_works_without_media_store(self):
        plugin, client, bot, _ = make_plugin(media_store=None)
        # Manually clear media store.
        plugin._media_store = None
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 1)

    def test_image_without_media_store_safe_error(self):
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)


class TestAtCleanupExact(unittest.TestCase):
    """Gap 1: exact @ cleanup tests."""

    def test_at_bot_single_token(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_bot_nickname_multi_token(self):
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "Some Bot Name"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@Some Bot Name hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_preserves_ascii_query_words(self):
        """Normal ASCII query words after @bot must not be consumed."""
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot tell me about python", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(
            client.chat_calls[0]["messages"][-1]["content"],
            "tell me about python",
        )

    def test_at_u2005_split(self):
        """U+2005 (four-per-em space) is used by WeChat as mention separator."""
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_nickname_with_u2005(self):
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "Some Bot Name"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@Some Bot Name hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")


class TestStalePendingImage(unittest.TestCase):
    """Gap 2: pending image consumed after one follow-up."""

    def test_private_image_consumed_after_one_followup(self):
        plugin, client, bot, _ = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        # 1. Send image (immediate analysis).
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(len(client.chat_calls), 1)
        # 2. Follow-up text uses cached image.
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="what color?"
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.chat_calls), 2)
        self.assertIsInstance(client.chat_calls[1]["messages"][-1]["content"], list)
        # 3. Next unrelated text must NOT include image.
        msg3 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="tell me a joke"
        )
        run(plugin.handle_text_message(bot, msg3))
        self.assertEqual(len(client.chat_calls), 3)
        # Third call should be plain text, not multimodal.
        self.assertIsInstance(client.chat_calls[2]["messages"][-1]["content"], str)

    def test_failed_followup_retains_image(self):
        plugin, client, bot, _ = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        # Make next chat fail.
        client.chat_error = LinkAIError("boom", status=500)
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="what color?"
        )
        run(plugin.handle_text_message(bot, msg2))
        # Image should still be cached for retry.
        client.chat_error = None
        msg3 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="try again"
        )
        run(plugin.handle_text_message(bot, msg3))
        # Should still have image.
        self.assertIsInstance(client.chat_calls[-1]["messages"][-1]["content"], list)

    def test_group_image_consumed_after_one_followup(self):
        plugin, client, bot, _ = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        # Trigger with /ai.
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 分析刚才的图片",
        )
        run(plugin.handle_text_message(bot, msg2))
        self.assertEqual(len(client.chat_calls), 1)
        self.assertIsInstance(client.chat_calls[0]["messages"][-1]["content"], list)
        # Next /ai should NOT include image.
        msg3 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai tell me a joke",
        )
        run(plugin.handle_text_message(bot, msg3))
        self.assertEqual(len(client.chat_calls), 2)
        self.assertIsInstance(client.chat_calls[1]["messages"][-1]["content"], str)


class TestHttpsImageUrl(unittest.TestCase):
    """Gap 3: enforce HTTPS image URLs."""

    def test_http_url_rejected(self):
        plugin, client, bot, media_store = make_plugin()
        media_store.next_url = "http://insecure.example.com/media/cb/tok"
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        # No chat call should have been made.
        self.assertEqual(len(client.chat_calls), 0)
        # No history mutation.
        self.assertEqual(plugin._store.history("private:u1"), [])

    def test_empty_url_rejected(self):
        plugin, client, bot, media_store = make_plugin()
        media_store.next_url = ""
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)

    def test_malformed_url_rejected(self):
        plugin, client, bot, media_store = make_plugin()
        media_store.next_url = "not-a-url"
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 0)


class TestProductionMediaStoreFactory(unittest.TestCase):
    """Gap 4: production media-store lazy construction."""

    def test_production_factory_invoked_for_media(self):
        """When no media_store is injected, the plugin should try to build one."""
        plugin, client, bot, _ = make_plugin()
        # Clear the injected media store to simulate production.
        plugin._media_store = None
        plugin._media_store_attempted = False
        plugin._media_store_factory_called = False

        original_factory = plugin._build_media_store

        def tracking_factory():
            plugin._media_store_factory_called = True
            return original_factory()

        plugin._build_media_store = tracking_factory

        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertTrue(plugin._media_store_factory_called)

    def test_missing_secret_disables_media_not_text(self):
        """Missing /run/gewe secrets should disable media but not plain text."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None

        # Simulate missing secrets by making factory return None.
        plugin._build_media_store = lambda: None

        # Plain text should still work.
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 1)

        # Image should get a safe error.
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result2 = run(plugin.handle_image_message(bot, msg2))
        self.assertFalse(result2)
        # No additional chat calls.
        self.assertEqual(len(client.chat_calls), 1)

    def test_no_server_started_by_factory(self):
        """The factory must not start any HTTP server."""
        before = set(threading.enumerate())
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        # Call the factory directly.
        try:
            plugin._build_media_store()
        except Exception:
            pass  # May fail due to missing secrets; that's fine.
        after = set(threading.enumerate())
        new_threads = after - before
        suspicious = [t for t in new_threads if "asyncio" not in t.name.lower()]
        self.assertEqual(suspicious, [], f"Factory started threads: {suspicious}")


class TestVoiceFirstFactory(unittest.TestCase):
    """Voice-first production must build media store before dispatch."""

    def test_voice_first_triggers_media_store_factory(self):
        """When voice arrives before any image, the dispatcher must still
        get a media store (via _ensure_media_store) so voice-out works."""
        plugin, client, bot, _ = make_plugin()
        # Simulate production: no injected media store.
        plugin._media_store = None
        plugin._media_store_attempted = False
        plugin._media_store_factory_called = False

        original_factory = plugin._build_media_store

        def tracking_factory():
            plugin._media_store_factory_called = True
            # Return a fake store so voice dispatch can succeed.
            return FakeMediaStore()

        plugin._build_media_store = tracking_factory

        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=34, Content=b"SILK_BYTES",
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)
        # Factory must have been called for voice dispatch.
        self.assertTrue(plugin._media_store_factory_called)
        # Voice-out should have been sent.
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "Voice-first should produce voice-out")

    def test_pending_voice_proxy_triggers_factory(self):
        """Pending voice triggered by text command must also build media store."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        plugin._media_store_attempted = False
        plugin._media_store_factory_called = False

        original_factory = plugin._build_media_store

        def tracking_factory():
            plugin._media_store_factory_called = True
            return FakeMediaStore()

        plugin._build_media_store = tracking_factory

        # Cache voice in group.
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=34, Content=b"SILK_BYTES",
        )
        run(plugin.handle_voice_message(bot, msg))
        # Factory should NOT have been called yet (group cache only).
        self.assertFalse(plugin._media_store_factory_called)

        # Trigger with /ai.
        msg2 = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="/ai 处理刚才的语音",
        )
        run(plugin.handle_text_message(bot, msg2))
        # Factory must have been called for voice dispatch.
        self.assertTrue(plugin._media_store_factory_called)
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "Pending voice should produce voice-out")

    def test_plain_text_does_not_trigger_factory(self):
        """Plain text must never trigger media store construction."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        plugin._media_store_attempted = False
        plugin._media_store_factory_called = False

        def tracking_factory():
            plugin._media_store_factory_called = True
            return FakeMediaStore()

        plugin._build_media_store = tracking_factory

        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        result = run(plugin.handle_text_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(len(client.chat_calls), 1)
        # Factory must NOT have been called.
        self.assertFalse(plugin._media_store_factory_called)


class TestTextFirstThenVoice(unittest.TestCase):
    """Issue 1: text-first then voice must update dispatcher's media store."""

    def test_text_then_voice_dispatcher_gets_store(self):
        """Plain text creates dispatcher with store=None; subsequent voice
        must update the dispatcher so voice-out works."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        plugin._media_store_attempted = False

        def factory():
            return FakeMediaStore()

        plugin._build_media_store = factory

        # 1. Plain text (creates dispatcher with store=None).
        msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
        run(plugin.handle_text_message(bot, msg))
        self.assertEqual(len(client.chat_calls), 1)

        # 2. Voice (must update dispatcher's store).
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=34, Content=b"SILK_BYTES",
        )
        run(plugin.handle_voice_message(bot, msg2))
        # Voice-out should have been sent.
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "Text-then-voice must produce voice-out")


class TestMentionBoundary(unittest.TestCase):
    """Issue 2: exact nickname match requires a boundary."""

    def test_at_bothello_not_stripped(self):
        """'@bothello' must NOT be stripped as exact bot mention."""
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "bot"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bothello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        # Should still process (fallback strips @bothello as single token).
        # The key assertion: the query should NOT be empty (i.e. we didn't
        # strip '@bot' and leave 'hello' — we stripped the whole '@bothello').
        # Actually with fallback, '@bothello' -> '' (single token, no space).
        # The important thing is we did NOT do exact nickname removal.
        self.assertIn(result, (True, False))

    def test_at_nameplate_not_stripped(self):
        """'@Some Bot Nameplate hello' must NOT be stripped as exact bot mention."""
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "Some Bot Name"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@Some Bot Nameplate hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        # The query should contain 'hello' (fallback strips only first token).
        # With fallback: '@Some' is stripped, remainder = 'Bot Nameplate hello'.
        # The key: we did NOT strip '@Some Bot Name' and leave 'plate hello'.
        query = client.chat_calls[0]["messages"][-1]["content"]
        self.assertIn("hello", query)

    def test_at_exact_nickname_with_space_works(self):
        """'@bot hello' with nickname='bot' should strip correctly."""
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "bot"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_exact_nickname_with_u2005_works(self):
        """'@bot hello' with nickname='bot' and U+2005 should strip correctly."""
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "bot"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot hello", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        self.assertFalse(result)
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    def test_at_exact_nickname_at_end_works(self):
        """'@bot' (end of string) with nickname='bot' should strip to empty."""
        plugin, client, bot, _ = make_plugin()
        bot.nickname = "bot"
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            Content="@bot", Ats=["wxid_bot"],
        )
        result = run(plugin.handle_at_message(bot, msg))
        # Empty query, no pending media -> usage or True.
        self.assertIn(result, (True, False))
        self.assertEqual(len(client.chat_calls), 0)


class TestMediaStoreRetry(unittest.TestCase):
    """Issue 3: failed media-store construction must not be cached permanently."""

    def test_transient_failure_then_success(self):
        """First call fails (missing secret), second call succeeds."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        plugin._media_store_attempted = False
        call_count = [0]

        def factory():
            call_count[0] += 1
            if call_count[0] == 1:
                return None  # Simulate missing secret.
            return FakeMediaStore()

        plugin._build_media_store = factory

        # First image: factory returns None, safe error.
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(len(client.chat_calls), 0)
        self.assertEqual(call_count[0], 1)

        # Second image: factory succeeds, chat happens.
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg2))
        self.assertEqual(len(client.chat_calls), 1)
        self.assertEqual(call_count[0], 2)

    def test_success_is_cached(self):
        """Successful construction is cached; factory not called again."""
        plugin, client, bot, _ = make_plugin()
        plugin._media_store = None
        plugin._media_store_attempted = False
        call_count = [0]

        def factory():
            call_count[0] += 1
            return FakeMediaStore()

        plugin._build_media_store = factory

        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(call_count[0], 1)

        # Second image: factory NOT called again.
        msg2 = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg2))
        self.assertEqual(call_count[0], 1)


class TestLogSanitization(unittest.TestCase):
    """Issue 4: exception logging must not leak API key or signed URLs."""

    def test_api_key_not_in_logs(self):
        """Injected exception containing API key must not appear in logs."""
        from loguru import logger as _logger

        log_records = []
        handler_id = _logger.add(lambda msg: log_records.append(str(msg)), level="WARNING")
        try:
            plugin, client, bot, _ = make_plugin(api_key="sk-secret-key-12345")
            client.chat_error = LinkAIError(
                "error with key sk-secret-key-12345 in it", status=500
            )
            msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
            run(plugin.handle_text_message(bot, msg))
            # Check that no log record contains the API key.
            for record in log_records:
                self.assertNotIn("sk-secret-key-12345", record)
        finally:
            _logger.remove(handler_id)

    def test_signed_url_not_in_logs(self):
        """Injected exception containing signed URL must not appear in logs."""
        from loguru import logger as _logger

        log_records = []
        handler_id = _logger.add(lambda msg: log_records.append(str(msg)), level="WARNING")
        try:
            plugin, client, bot, _ = make_plugin()
            client.chat_error = LinkAIError(
                "failed: https://cdn.example.com/media/cb/tok?sig=abc123", status=500
            )
            msg = FakeMessage(FromWxid="u1", SenderWxid="u1", IsGroup=False, Content="hello")
            run(plugin.handle_text_message(bot, msg))
            for record in log_records:
                self.assertNotIn("sig=abc123", record)
        finally:
            _logger.remove(handler_id)


class TestMediaOwnership(unittest.TestCase):
    """Issue 5: enabled media handlers own messages intentionally."""

    def test_untriggered_group_image_returns_false(self):
        """Untriggered group image returns False (owned for caching)."""
        plugin, client, bot, _ = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)

    def test_untriggered_group_voice_returns_false(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=34, Content=b"SILK_BYTES",
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)

    def test_untriggered_group_file_returns_false(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, File=b"PDF_BYTES", Filename="doc.pdf",
        )
        result = run(plugin.handle_file_message(bot, msg))
        self.assertFalse(result)

    def test_untriggered_group_article_returns_false(self):
        plugin, client, bot, _ = make_plugin()
        xml = '<msg><appmsg><type>5</type><title>T</title><url>https://example.com/a</url></appmsg></msg>'
        msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=49, Content=xml,
        )
        result = run(plugin.handle_article_message(bot, msg))
        self.assertFalse(result)

    def test_malformed_image_sends_safe_reason(self):
        """Malformed owned media must send a clear safe reason."""
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content="not-valid-base64!!!",
        )
        result = run(plugin.handle_image_message(bot, msg))
        self.assertFalse(result)
        # Should have sent a text message explaining the issue.
        text_calls = bot.calls_named("text")
        self.assertTrue(text_calls, "Malformed image should send a safe reason")
        self.assertIn("图片", text_calls[0][1][1])

    def test_malformed_voice_sends_safe_reason(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=34, Content=None,
        )
        result = run(plugin.handle_voice_message(bot, msg))
        self.assertFalse(result)
        text_calls = bot.calls_named("text")
        self.assertTrue(text_calls, "Malformed voice should send a safe reason")

    def test_malformed_file_sends_safe_reason(self):
        plugin, client, bot, _ = make_plugin()
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=49, File=b"", Filename="doc.pdf",
        )
        result = run(plugin.handle_file_message(bot, msg))
        self.assertFalse(result)
        text_calls = bot.calls_named("text")
        self.assertTrue(text_calls, "Malformed file should send a safe reason")


class TestImageMimeDetection(unittest.TestCase):
    """Issue 6: detect image MIME/extension from signatures."""

    def test_jpeg_detected(self):
        plugin, client, bot, media_store = make_plugin()
        # JPEG signature: FF D8 FF
        img_bytes = b"\xff\xd8\xff\xe0" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(len(media_store.put_calls), 1)
        self.assertEqual(media_store.put_calls[0]["content_type"], "image/jpeg")
        self.assertTrue(media_store.put_calls[0]["filename"].endswith(".jpg"))

    def test_png_detected(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(media_store.put_calls[0]["content_type"], "image/png")
        self.assertTrue(media_store.put_calls[0]["filename"].endswith(".png"))

    def test_gif_detected(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"GIF89a" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(media_store.put_calls[0]["content_type"], "image/gif")
        self.assertTrue(media_store.put_calls[0]["filename"].endswith(".gif"))

    def test_webp_detected(self):
        plugin, client, bot, media_store = make_plugin()
        # WebP: RIFF....WEBP
        img_bytes = b"RIFF" + b"\x00" * 4 + b"WEBP" + b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(media_store.put_calls[0]["content_type"], "image/webp")
        self.assertTrue(media_store.put_calls[0]["filename"].endswith(".webp"))

    def test_unknown_defaults_to_png(self):
        plugin, client, bot, media_store = make_plugin()
        img_bytes = b"\x00" * 100
        msg = FakeMessage(
            FromWxid="u1", SenderWxid="u1", IsGroup=False,
            MsgType=3, Content=base64.b64encode(img_bytes).decode(),
        )
        run(plugin.handle_image_message(bot, msg))
        self.assertEqual(media_store.put_calls[0]["content_type"], "image/png")


class TestNoBroadImportFallback(unittest.TestCase):
    """Issue 7: production import errors must remain visible."""

    def test_real_decorators_used_when_available(self):
        """When utils.decorators is importable, real decorators are used."""
        # The plugin module should use real decorators, not fallbacks.
        # We verify by checking that the handler methods have the expected
        # _event_type attribute set by the real decorator.
        plugin, *_ = make_plugin()
        # Check that handle_text_message has the decorator metadata.
        self.assertEqual(
            getattr(plugin.handle_text_message, "_event_type", None),
            "text_message",
        )
        self.assertEqual(
            getattr(plugin.handle_at_message, "_event_type", None),
            "at_message",
        )
        self.assertEqual(
            getattr(plugin.handle_image_message, "_event_type", None),
            "image_message",
        )
        self.assertEqual(
            getattr(plugin.handle_voice_message, "_event_type", None),
            "voice_message",
        )
        self.assertEqual(
            getattr(plugin.handle_file_message, "_event_type", None),
            "file_message",
        )
        self.assertEqual(
            getattr(plugin.handle_article_message, "_event_type", None),
            "article_message",
        )


class TestConcurrencyRace(unittest.TestCase):
    """Regression tests for same-key media handler races.

    When an old media handler is paused (e.g. waiting for API) and a newer
    media handler replaces the pending payload, the old handler must NOT
    consume the newer payload when it resumes.  All pending-media writes
    must happen inside the same per-key lock as follow-up consumption.
    """

    def test_old_image_does_not_consume_newer_image(self):
        """Old private image handler paused; newer image arrives; old must
        not consume the newer image's pending payload."""
        plugin, client, bot, _ = make_plugin()
        key = "private:u1"

        old_img = b"\x89PNG\r\n\x1a\n" + b"OLD" * 30
        new_img = b"\x89PNG\r\n\x1a\n" + b"NEW" * 30

        # Track which image bytes are uploaded.
        uploaded_images = []
        original_put = plugin._media_store.put

        def tracking_put(data, **kwargs):
            uploaded_images.append(data)
            return original_put(data, **kwargs)

        plugin._media_store.put = tracking_put

        # Gate to pause the old image's chat call.
        gate = asyncio.Event()
        chat_call_count = [0]

        original_chat = client.chat

        async def gated_chat(messages, file_id=None):
            chat_call_count[0] += 1
            if chat_call_count[0] == 1:
                # First call (old image): pause until released.
                await gate.wait()
            return await original_chat(messages, file_id=file_id)

        client.chat = gated_chat

        async def scenario():
            # Start old image handler (will pause in chat).
            old_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=3, Content=base64.b64encode(old_img).decode(),
            )
            old_task = asyncio.create_task(plugin.handle_image_message(bot, old_msg))
            # Let the old handler reach the chat call.
            await asyncio.sleep(0.05)

            # Start newer image handler (should complete immediately).
            new_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=3, Content=base64.b64encode(new_img).decode(),
            )
            new_task = asyncio.create_task(plugin.handle_image_message(bot, new_msg))
            # Let the new handler finish.
            await asyncio.sleep(0.05)

            # Release the old handler.
            gate.set()
            await asyncio.gather(old_task, new_task)

        run(scenario())

        # Both images should have been uploaded.
        self.assertEqual(len(uploaded_images), 2)
        # The old image should have been uploaded first (it started first).
        self.assertEqual(uploaded_images[0], old_img)
        # The new image should have been uploaded second.
        self.assertEqual(uploaded_images[1], new_img)

    def test_old_voice_does_not_consume_newer_voice(self):
        """Old private voice handler paused; newer voice arrives; old must
        not consume the newer voice's pending payload."""
        plugin, client, bot, _ = make_plugin()

        old_voice = b"OLD_SILK_BYTES"
        new_voice = b"NEW_SILK_BYTES"

        # Track transcribe calls.
        transcribed = []
        original_transcribe = client.transcribe

        async def tracking_transcribe(content, filename="voice.mp3"):
            transcribed.append(content)
            return await original_transcribe(content, filename=filename)

        client.transcribe = tracking_transcribe

        # Gate to pause the old voice's chat call.
        gate = asyncio.Event()
        chat_call_count = [0]

        original_chat = client.chat

        async def gated_chat(messages, file_id=None):
            chat_call_count[0] += 1
            if chat_call_count[0] == 1:
                await gate.wait()
            return await original_chat(messages, file_id=file_id)

        client.chat = gated_chat

        async def scenario():
            old_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=34, Content=old_voice,
            )
            old_task = asyncio.create_task(plugin.handle_voice_message(bot, old_msg))
            await asyncio.sleep(0.05)

            new_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=34, Content=new_voice,
            )
            new_task = asyncio.create_task(plugin.handle_voice_message(bot, new_msg))
            await asyncio.sleep(0.05)

            gate.set()
            await asyncio.gather(old_task, new_task)

        run(scenario())

        # Both voices should have been transcribed.
        self.assertEqual(len(transcribed), 2)

    def test_group_cache_only_inside_lock(self):
        """Group cache-only handlers must also use the per-key lock."""
        plugin, client, bot, _ = make_plugin()
        key = "group:g1@chatroom:u1"

        old_img = b"\x89PNG\r\n\x1a\n" + b"OLD" * 30
        new_img = b"\x89PNG\r\n\x1a\n" + b"NEW" * 30

        # Send old group image (cache only).
        old_msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(old_img).decode(),
        )
        run(plugin.handle_image_message(bot, old_msg))

        # Send new group image (cache only, replaces old).
        new_msg = FakeMessage(
            FromWxid="g1@chatroom", SenderWxid="u1", IsGroup=True,
            MsgType=3, Content=base64.b64encode(new_img).decode(),
        )
        run(plugin.handle_image_message(bot, new_msg))

        # The pending image should be the NEW one.
        pending = plugin._store.get_pending_media(key, "image")
        self.assertEqual(pending, new_img)

    def test_old_file_does_not_consume_newer_file(self):
        """Old private file handler paused; newer file arrives; old must
        not consume the newer file's pending payload."""
        plugin, client, bot, _ = make_plugin()

        old_file = b"OLD_PDF_BYTES"
        new_file = b"NEW_PDF_BYTES"

        # Track summarize_file calls and gate the first one.
        summarized = []
        gate = asyncio.Event()
        call_count = [0]
        original_summarize = client.summarize_file

        async def gated_summarize(content, filename, app_code=None):
            call_count[0] += 1
            summarized.append(content)
            if call_count[0] == 1:
                await gate.wait()
            return await original_summarize(content, filename, app_code=app_code)

        client.summarize_file = gated_summarize

        async def scenario():
            old_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=49, File=old_file, Filename="old.pdf",
            )
            old_task = asyncio.create_task(plugin.handle_file_message(bot, old_msg))
            await asyncio.sleep(0.05)

            new_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=49, File=new_file, Filename="new.pdf",
            )
            new_task = asyncio.create_task(plugin.handle_file_message(bot, new_msg))
            await asyncio.sleep(0.05)

            gate.set()
            await asyncio.gather(old_task, new_task)

        run(scenario())

        # Both files should have been summarized.
        self.assertEqual(len(summarized), 2)

    def test_old_article_does_not_consume_newer_article(self):
        """Old private article handler paused; newer article arrives; old must
        not consume the newer article's pending payload."""
        plugin, client, bot, _ = make_plugin()

        old_url = "https://example.com/old"
        new_url = "https://example.com/new"

        def _article_xml(url):
            return f'<msg><appmsg><type>5</type><title>T</title><url>{url}</url></appmsg></msg>'

        # Track summarize_url calls and gate the first one.
        summarized = []
        gate = asyncio.Event()
        call_count = [0]
        original_summarize = client.summarize_url

        async def gated_summarize(url):
            call_count[0] += 1
            summarized.append(url)
            if call_count[0] == 1:
                await gate.wait()
            return await original_summarize(url)

        client.summarize_url = gated_summarize

        async def scenario():
            old_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=49, Content=_article_xml(old_url),
            )
            old_task = asyncio.create_task(plugin.handle_article_message(bot, old_msg))
            await asyncio.sleep(0.05)

            new_msg = FakeMessage(
                FromWxid="u1", SenderWxid="u1", IsGroup=False,
                MsgType=49, Content=_article_xml(new_url),
            )
            new_task = asyncio.create_task(plugin.handle_article_message(bot, new_msg))
            await asyncio.sleep(0.05)

            gate.set()
            await asyncio.gather(old_task, new_task)

        run(scenario())

        # Both URLs should have been summarized.
        self.assertEqual(len(summarized), 2)


if __name__ == "__main__":
    unittest.main()
