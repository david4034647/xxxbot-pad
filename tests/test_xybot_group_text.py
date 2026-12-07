"""Regression tests for XYBot.process_text_message group sender parsing.

Production bug: ``process_text_message`` replaced ``"\\n"`` with ``" "``
BEFORE splitting on the ``":\\n"`` sender delimiter.  That destroyed the
delimiter, so ``SenderWxid`` was always set to the bot itself and the
sender prefix remained in ``Content``.

These tests drive the real ``XYBot.process_text_message`` with realistic
group dict messages and assert the sender/content split is correct.
"""

from __future__ import annotations

import asyncio
import os
import sys
import types
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

# Make project root importable.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Stub heavy optional deps so xybot can be imported without native services.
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


# Stub the native WechatAPI import chain.  xybot imports
# ``from WechatAPI import WechatAPIClient`` and ``from WechatAPI.Client.protect
# import protector`` at module load time.  We only need a no-op protector.
# Force-override any partially-initialized module from other test imports.
_wechatapi = types.ModuleType("WechatAPI")
_wechatapi_client = types.ModuleType("WechatAPI.Client")
_wechatapi_client_protect = types.ModuleType("WechatAPI.Client.protect")

class _Protector:
    def check(self, *a, **kw):
        return False

_wechatapi_client_protect.protector = _Protector()
_wechatapi.WechatAPIClient = object  # placeholder; never instantiated

sys.modules["WechatAPI"] = _wechatapi
sys.modules["WechatAPI.Client"] = _wechatapi_client
sys.modules["WechatAPI.Client.protect"] = _wechatapi_client_protect


from utils.xybot import XYBot  # noqa: E402


def _make_bot() -> XYBot:
    """Build an XYBot with stubbed-out DB and bot client.

    We bypass ``__init__`` because it reads ``main_config.toml`` and opens
    the message DB.  Only the attributes used by ``process_text_message``
    are populated.
    """
    bot = XYBot.__new__(XYBot)
    bot.bot = MagicMock()
    bot.wxid = "wxid_bot"
    bot.nickname = "Bot"
    bot.alias = ""
    bot.phone = ""
    bot.ignore_protection = True
    bot.group_wakeup_words = ["bot"]
    bot.enable_group_wakeup = False  # skip group wakeup path
    bot.ignore_mode = "None"
    bot.whitelist = []
    bot.blacklist = []
    bot.msg_db = MagicMock()
    bot.msg_db.save_message = AsyncMock()
    return bot


def _group_message(sender: str, body: str, *, ats: list | None = None) -> dict:
    """Construct a realistic group text dict as XYBot receives it."""
    return {
        "MsgId": "12345",
        "MsgType": 1,
        "FromWxid": "room@chatroom",
        "ToWxid": "wxid_bot",
        "Content": {"string": f"{sender}:\n{body}"},
        "MsgSource": "",
        "Ats": ats or [],
    }


class ProcessTextGroupSenderTests(unittest.IsolatedAsyncioTestCase):
    """Regression: group text must split sender prefix before flattening newlines."""

    async def test_group_text_sender_extracted(self):
        bot = _make_bot()
        msg = _group_message("wxid_alice", "hello")
        # Patch EventManager.emit so we don't trigger plugin dispatch.
        with patch("utils.xybot.EventManager.emit", new=AsyncMock()):
            await bot.process_text_message(msg)
        self.assertEqual(msg["SenderWxid"], "wxid_alice")
        self.assertEqual(msg["Content"], "hello")
        self.assertTrue(msg["IsGroup"])

    async def test_group_text_multiline_body_preserved(self):
        bot = _make_bot()
        msg = _group_message("wxid_alice", "line1\nline2")
        with patch("utils.xybot.EventManager.emit", new=AsyncMock()):
            await bot.process_text_message(msg)
        self.assertEqual(msg["SenderWxid"], "wxid_alice")
        # Remaining newlines in the body are flattened to spaces.
        self.assertEqual(msg["Content"], "line1 line2")

    async def test_group_text_no_prefix_falls_back_to_bot(self):
        # When there is no "wxid:\n" prefix the sender is the bot itself
        # (matches existing fallback semantics for self-sent group text).
        bot = _make_bot()
        msg = {
            "MsgId": "1",
            "MsgType": 1,
            "FromWxid": "room@chatroom",
            "ToWxid": "wxid_bot",
            "Content": {"string": "self sent message"},
            "MsgSource": "",
        }
        with patch("utils.xybot.EventManager.emit", new=AsyncMock()):
            await bot.process_text_message(msg)
        self.assertEqual(msg["SenderWxid"], "wxid_bot")
        self.assertEqual(msg["Content"], "self sent message")

    async def test_two_senders_map_to_distinct_linkai_keys(self):
        """Two different group senders must produce different LinkAI keys.

        This is the downstream impact of the bug: if SenderWxid is always
        the bot, both users collapse onto one conversation key.
        """
        from plugins.LinkAI.main import LinkAI

        bot = _make_bot()
        msg_a = _group_message("wxid_alice", "hello")
        msg_b = _group_message("wxid_bob", "hello")
        with patch("utils.xybot.EventManager.emit", new=AsyncMock()):
            await bot.process_text_message(msg_a)
            await bot.process_text_message(msg_b)
        key_a = LinkAI._key_for(msg_a)
        key_b = LinkAI._key_for(msg_b)
        self.assertNotEqual(key_a, key_b)
        self.assertIn("wxid_alice", key_a)
        self.assertIn("wxid_bob", key_b)

    async def test_private_text_unchanged(self):
        bot = _make_bot()
        msg = {
            "MsgId": "1",
            "MsgType": 1,
            "FromWxid": "wxid_alice",
            "ToWxid": "wxid_bot",
            "Content": {"string": "hi"},
            "MsgSource": "",
        }
        with patch("utils.xybot.EventManager.emit", new=AsyncMock()):
            await bot.process_text_message(msg)
        self.assertEqual(msg["SenderWxid"], "wxid_alice")
        self.assertEqual(msg["Content"], "hi")
        self.assertFalse(msg["IsGroup"])


if __name__ == "__main__":
    unittest.main()
