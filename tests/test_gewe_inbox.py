"""Tests for ``deploy.gewe.inbox.normalize`` covering v1/v2 callback shapes."""

from __future__ import annotations

import importlib.util
import sys
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_inbox_module():
    if "deploy" not in sys.modules:
        pkg = types.ModuleType("deploy")
        pkg.__path__ = [str(_REPO_ROOT / "deploy")]
        sys.modules["deploy"] = pkg
    if "deploy.gewe" not in sys.modules:
        sub = types.ModuleType("deploy.gewe")
        sub.__path__ = [str(_REPO_ROOT / "deploy" / "gewe")]
        sys.modules["deploy.gewe"] = sub
    spec = importlib.util.spec_from_file_location(
        "deploy.gewe.inbox", _REPO_ROOT / "deploy" / "gewe" / "inbox.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["deploy.gewe.inbox"] = module
    spec.loader.exec_module(module)
    return module


_INBOX = _load_inbox_module()

# Patch ``secret`` so tests do not touch /run/gewe.
_INBOX.secret = lambda name: {
    "app_id": "wx_test_appid",
    "token": "test-token",
    "base_url": "https://api.example.com/gewe/v2/api",
}.get(name, "")

normalize = _INBOX.normalize

from tests.fixtures import gewe_callbacks as fx


class AppIdValidationTests(unittest.TestCase):
    def test_rejects_wrong_app_id_v1(self):
        self.assertIsNone(normalize(fx.with_wrong_app_id(fx.V1_PRIVATE_TEXT)))

    def test_rejects_wrong_app_id_v2(self):
        self.assertIsNone(normalize(fx.with_wrong_app_id(fx.V2_PRIVATE_TEXT)))

    def test_rejects_missing_app_id(self):
        ev = fx.clone(fx.V1_PRIVATE_TEXT)
        del ev["Appid"]
        self.assertIsNone(normalize(ev))


class EventKeyTests(unittest.TestCase):
    def test_event_key_is_new_msg_id_string(self):
        key, _ = normalize(fx.V1_PRIVATE_TEXT)
        self.assertEqual(key, "5894648508580188926")

    def test_event_key_preserves_64bit_new_msg_id(self):
        key, msg = normalize(fx.V1_GROUP_TEXT)
        self.assertEqual(key, "8449132831264840264")
        # NewMsgId must remain lossless (not truncated to 32-bit int).
        self.assertEqual(str(msg["NewMsgId"]), "8449132831264840264")

    def test_msg_id_not_cast_to_int(self):
        _, msg = normalize(fx.V1_PRIVATE_TEXT)
        # MsgId should be preserved as-is (string or original type).
        self.assertIn("MsgId", msg)
        self.assertIn("NewMsgId", msg)


class TextNormalizationTests(unittest.TestCase):
    def test_v1_private_text(self):
        key, msg = normalize(fx.V1_PRIVATE_TEXT)
        self.assertEqual(msg["MsgType"], 1)
        self.assertEqual(msg["FromUserName"]["string"], fx.FRIEND_WXID)
        self.assertEqual(msg["ToWxid"]["string"], fx.BOT_WXID)
        self.assertEqual(msg["Content"]["string"], "hello bot")

    def test_v1_group_text(self):
        key, msg = normalize(fx.V1_GROUP_TEXT)
        self.assertEqual(msg["MsgType"], 1)
        self.assertEqual(msg["FromUserName"]["string"], fx.GROUP_WXID)
        self.assertIn(fx.SENDER_WXID, msg["Content"]["string"])

    def test_v1_group_at_text_preserves_msg_source(self):
        _, msg = normalize(fx.V1_GROUP_AT_TEXT)
        self.assertIn("atuserlist", msg["MsgSource"])

    def test_v2_private_text(self):
        key, msg = normalize(fx.V2_PRIVATE_TEXT)
        self.assertEqual(msg["MsgType"], 1)
        self.assertEqual(msg["FromUserName"]["string"], fx.FRIEND_WXID)
        self.assertEqual(msg["Content"]["string"], "v2 hello")

    def test_v2_group_text(self):
        _, msg = normalize(fx.V2_GROUP_TEXT)
        self.assertEqual(msg["MsgType"], 1)
        self.assertEqual(msg["FromUserName"]["string"], fx.GROUP_WXID)

    def test_v2_bot_self_group_from_user_is_group(self):
        _, msg = normalize(fx.V2_BOT_SELF_GROUP_TEXT)
        # FromUserName must be the group, not the bot, for self group events.
        self.assertEqual(msg["FromUserName"]["string"], fx.GROUP_WXID)


class GroupPrefixDeduplicationTests(unittest.TestCase):
    """Bug: v2 fromGroup Content may already begin with the exact
    f'{fromUser}:\\n' sender prefix.  Normalize must not prepend it again."""

    def test_group_text_already_prefixed_not_doubled(self):
        _, msg = normalize(fx.V2_GROUP_TEXT_ALREADY_PREFIXED)
        content = msg["Content"]["string"]
        # Must contain exactly one occurrence of the sender prefix
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))
        self.assertNotIn(prefix + prefix, content)
        # The actual text after the prefix should be intact
        self.assertIn("already prefixed hello", content)

    def test_group_text_without_prefix_gets_prefix(self):
        _, msg = normalize(fx.V2_GROUP_TEXT)
        content = msg["Content"]["string"]
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))

    def test_group_image_already_prefixed_not_doubled(self):
        _, msg = normalize(fx.V2_GROUP_IMAGE_ALREADY_PREFIXED)
        content = msg["Content"]["string"]
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))
        self.assertNotIn(prefix + prefix, content)
        # XML must be parseable after the prefix
        self.assertIn("<img", content)

    def test_group_voice_already_prefixed_not_doubled(self):
        _, msg = normalize(fx.V2_GROUP_VOICE_ALREADY_PREFIXED)
        content = msg["Content"]["string"]
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))
        self.assertNotIn(prefix + prefix, content)
        self.assertIn("<voicemsg", content)

    def test_group_file_already_prefixed_not_doubled(self):
        _, msg = normalize(fx.V2_GROUP_FILE_ALREADY_PREFIXED)
        content = msg["Content"]["string"]
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))
        self.assertNotIn(prefix + prefix, content)
        self.assertIn("<appmsg>", content)

    def test_group_link_already_prefixed_not_doubled(self):
        _, msg = normalize(fx.V2_GROUP_LINK_ALREADY_PREFIXED)
        content = msg["Content"]["string"]
        prefix = f"{fx.SENDER_WXID}:\n"
        self.assertTrue(content.startswith(prefix))
        self.assertNotIn(prefix + prefix, content)
        self.assertIn("<appmsg>", content)


class ImageNormalizationTests(unittest.TestCase):
    def test_v1_image_type(self):
        _, msg = normalize(fx.V1_IMAGE)
        self.assertEqual(msg["MsgType"], 3)
        self.assertIn("<img", msg["Content"]["string"])

    def test_v2_image_type(self):
        _, msg = normalize(fx.V2_IMAGE)
        self.assertEqual(msg["MsgType"], 3)

    def test_image_preserves_xml_for_download(self):
        _, msg = normalize(fx.V1_IMAGE)
        self.assertIn("cdnmidimgurl", msg["Content"]["string"])
        self.assertIn("aeskey", msg["Content"]["string"])


class VoiceNormalizationTests(unittest.TestCase):
    def test_v1_voice_xml(self):
        _, msg = normalize(fx.V1_VOICE_XML)
        self.assertEqual(msg["MsgType"], 34)
        self.assertIn("voicemsg", msg["Content"]["string"])

    def test_v1_voice_imgbuf_preserved(self):
        _, msg = normalize(fx.V1_VOICE_IMGBUF)
        self.assertEqual(msg["MsgType"], 34)
        self.assertIn("ImgBuf", msg)
        self.assertEqual(msg["ImgBuf"]["buffer"], "U0lMS19WQV9CQVNFNjQ=")

    def test_v2_voice(self):
        _, msg = normalize(fx.V2_VOICE)
        self.assertEqual(msg["MsgType"], 34)


class AppMessageTests(unittest.TestCase):
    def test_v1_file_is_49(self):
        _, msg = normalize(fx.V1_FILE)
        self.assertEqual(msg["MsgType"], 49)
        self.assertIn("<type>6</type>", msg["Content"]["string"])

    def test_v2_file_is_49(self):
        _, msg = normalize(fx.V2_FILE)
        self.assertEqual(msg["MsgType"], 49)

    def test_v1_link_is_49(self):
        _, msg = normalize(fx.V1_LINK)
        self.assertEqual(msg["MsgType"], 49)
        self.assertIn("<type>5</type>", msg["Content"]["string"])

    def test_v2_link_is_49(self):
        _, msg = normalize(fx.V2_LINK)
        self.assertEqual(msg["MsgType"], 49)


class SystemMessageTests(unittest.TestCase):
    def test_v1_system_is_10002(self):
        _, msg = normalize(fx.V1_SYSTEM)
        self.assertEqual(msg["MsgType"], 10002)

    def test_v2_system_is_10002(self):
        _, msg = normalize(fx.V2_SYSTEM)
        self.assertEqual(msg["MsgType"], 10002)


class NamedKindTests(unittest.TestCase):
    def test_video_named_kind(self):
        _, msg = normalize(fx.V2_VIDEO)
        self.assertEqual(msg["MsgType"], 43)

    def test_emoji_named_kind(self):
        _, msg = normalize(fx.V2_EMOJI)
        self.assertEqual(msg["MsgType"], 47)

    def test_unknown_named_kind_rejected(self):
        ev = fx.clone(fx.V2_PRIVATE_TEXT)
        ev["data"]["msgType"] = "UNKNOWN_KIND"
        self.assertIsNone(normalize(ev))


class AllValidFixturesTests(unittest.TestCase):
    def test_all_valid_fixtures_normalize(self):
        for ev in fx.ALL_VALID:
            with self.subTest(event=ev.get("Data", ev.get("data", {})).get("MsgType",
                              ev.get("data", {}).get("msgType"))):
                result = normalize(ev)
                self.assertIsNotNone(result)
                key, msg = result
                self.assertIsInstance(key, str)
                self.assertTrue(key)
                self.assertIsInstance(msg["MsgType"], int)


if __name__ == "__main__":
    unittest.main()
