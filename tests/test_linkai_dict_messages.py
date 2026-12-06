"""Integration regressions: LinkAI handlers must work with REAL dict messages.

Production bug: ``EventManager.emit`` passes ``copy.deepcopy(message)`` where
``message`` is a plain ``dict`` (the XYBot normalized shape).  LinkAI handlers
used ``getattr(message, 'Content', ...)`` which returns the default for dicts,
causing every handler to silently no-op.

These tests drive the REAL ``EventManager.emit`` with REAL dict messages and
assert that LinkAI produces the expected side effects (chat calls, replies,
pending-media cache entries, voice proxy output).
"""

from __future__ import annotations

import asyncio
import base64
import os
import sys
import types
import unittest
from unittest.mock import AsyncMock

# Ensure project root is importable.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Stub apscheduler (same as test_linkai_plugin.py).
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

from utils.event_manager import EventManager
from plugins.LinkAI.client import ChatResult
from plugins.LinkAI.main import LinkAI, _VoiceMessageProxy

from tests.test_linkai_plugin import (
    FakeBot,
    FakeClient,
    FakeMediaStore,
    fake_mp3_to_silk,
    fake_silk_decoder,
    make_plugin,
)


def _private_text_dict(content: str, sender: str = "wxid_user") -> dict:
    """Realistic private text dict as XYBot produces it."""
    return {
        "MsgId": "1001",
        "MsgType": 1,
        "FromWxid": sender,
        "ToWxid": "wxid_bot",
        "SenderWxid": sender,
        "IsGroup": False,
        "Content": content,
        "Ats": [],
    }


def _group_text_dict(content: str, sender: str = "wxid_alice") -> dict:
    return {
        "MsgId": "1002",
        "MsgType": 1,
        "FromWxid": "room@chatroom",
        "ToWxid": "wxid_bot",
        "SenderWxid": sender,
        "IsGroup": True,
        "Content": content,
        "Ats": [],
    }


def _group_at_dict(content: str, sender: str = "wxid_alice") -> dict:
    return {
        "MsgId": "1003",
        "MsgType": 1,
        "FromWxid": "room@chatroom",
        "ToWxid": "wxid_bot",
        "SenderWxid": sender,
        "IsGroup": True,
        "Content": content,
        "Ats": ["wxid_bot"],
    }


def _image_dict(*, is_group: bool = False, sender: str = "wxid_user") -> dict:
    # Minimal valid PNG header.
    png = base64.b64encode(b"\x89PNG\r\n\x1a\n" + b"\x00" * 32).decode()
    return {
        "MsgId": "1004",
        "MsgType": 3,
        "FromWxid": "room@chatroom" if is_group else sender,
        "ToWxid": "wxid_bot",
        "SenderWxid": sender,
        "IsGroup": is_group,
        "Content": png,
        "Ats": [],
    }


def _voice_dict(*, is_group: bool = False, sender: str = "wxid_user") -> dict:
    # Fake WAV bytes.
    wav = b"RIFF" + b"\x00" * 36 + b"WAVE_DATA"
    return {
        "MsgId": "1005",
        "MsgType": 34,
        "FromWxid": "room@chatroom" if is_group else sender,
        "ToWxid": "wxid_bot",
        "SenderWxid": sender,
        "IsGroup": is_group,
        "Content": wav,
        "Ats": [],
    }


class DictMessageIntegrationTests(unittest.IsolatedAsyncioTestCase):
    """Drive EventManager.emit with real dicts and assert LinkAI responds."""

    def setUp(self):
        # Snapshot and clear handlers so each test is isolated.
        self._saved_handlers = dict(EventManager._handlers)
        EventManager._handlers = {}

    def tearDown(self):
        EventManager._handlers = self._saved_handlers

    def _bind(self, plugin):
        EventManager.bind_instance(plugin)

    async def test_private_text_dict_triggers_chat(self):
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        msg = _private_text_dict("hello")
        await EventManager.emit("text_message", bot, msg)
        self.assertEqual(len(client.chat_calls), 1,
                         "dict private text must trigger LinkAI chat")
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    async def test_group_text_dict_with_prefix_triggers_chat(self):
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        msg = _group_text_dict("/ai hello")
        await EventManager.emit("text_message", bot, msg)
        self.assertEqual(len(client.chat_calls), 1,
                         "dict group /ai text must trigger LinkAI chat")
        self.assertEqual(client.chat_calls[0]["messages"][-1]["content"], "hello")

    async def test_group_at_dict_triggers_chat(self):
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        msg = _group_at_dict("@Bot hello")
        await EventManager.emit("at_message", bot, msg)
        self.assertEqual(len(client.chat_calls), 1,
                         "dict group @ message must trigger LinkAI chat")

    async def test_group_image_dict_caches_pending(self):
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        msg = _image_dict(is_group=True)
        await EventManager.emit("image_message", bot, msg)
        # Group image: cached, no API call.
        self.assertEqual(len(client.chat_calls), 0)
        key = plugin._key_for(msg)
        pending = plugin._store.get_pending_media(key, "image")
        self.assertIsNotNone(pending, "dict group image must be cached")

    async def test_private_voice_dict_triggers_transcribe_and_voice_out(self):
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        msg = _voice_dict(is_group=False)
        await EventManager.emit("voice_message", bot, msg)
        # Private voice: immediate transcribe + chat.
        self.assertEqual(len(client.transcribe_calls), 1,
                         "dict private voice must trigger transcription")
        self.assertEqual(len(client.chat_calls), 1,
                         "dict private voice must trigger chat after transcription")
        # Voice-out: the bot must have received a voice send.
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "dict private voice must produce voice-out")

    async def test_voice_proxy_wraps_dict_message(self):
        """_VoiceMessageProxy must expose MsgType=34 for dict messages."""
        inner = _private_text_dict("hello")
        proxy = _VoiceMessageProxy(inner)
        # The proxy must make MsgType read as 34.
        self.assertEqual(proxy.MsgType, 34)
        # Other fields must delegate to the inner dict.
        self.assertEqual(proxy.FromWxid, inner["FromWxid"])
        self.assertEqual(proxy.Content, inner["Content"])

    async def test_voice_proxy_dispatch_with_dict(self):
        """Full path: text trigger with pending voice must dispatch voice-out."""
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        # Seed a pending voice for the private key.
        key = "private:wxid_user"
        plugin._store.set_pending_media(key, "voice", b"RIFF" + b"\x00" * 36 + b"WAVE", 300)
        msg = _private_text_dict("语音")
        await EventManager.emit("text_message", bot, msg)
        # Must have transcribed and sent voice.
        self.assertEqual(len(client.transcribe_calls), 1)
        voice_calls = bot.calls_named("voice")
        self.assertTrue(voice_calls, "voice proxy dispatch must produce voice-out")

    async def test_dict_file_message(self):
        """Dict file message must reach the file handler."""
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        file_bytes = b"PDF_CONTENT"
        msg = {
            "MsgId": "1006",
            "MsgType": 49,
            "FromWxid": "wxid_user",
            "ToWxid": "wxid_bot",
            "SenderWxid": "wxid_user",
            "IsGroup": False,
            "File": file_bytes,
            "Filename": "report.pdf",
            "Content": "",
            "Ats": [],
        }
        await EventManager.emit("file_message", bot, msg)
        self.assertEqual(len(client.summarize_file_calls), 1,
                         "dict private file must trigger summarize_file")

    async def test_dict_article_message(self):
        """Dict article (link) message must reach the article handler."""
        plugin, client, bot, _ = make_plugin()
        self._bind(plugin)
        xml = (
            "<msg><appmsg><type>5</type><title>Example</title>"
            "<url>https://example.com/article</url></appmsg></msg>"
        )
        msg = {
            "MsgId": "1007",
            "MsgType": 49,
            "FromWxid": "wxid_user",
            "ToWxid": "wxid_bot",
            "SenderWxid": "wxid_user",
            "IsGroup": False,
            "Content": xml,
            "Ats": [],
        }
        await EventManager.emit("article_message", bot, msg)
        self.assertEqual(len(client.summarize_url_calls), 1,
                         "dict private article must trigger summarize_url")


if __name__ == "__main__":
    unittest.main()
