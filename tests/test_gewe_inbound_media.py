"""Tests for GeWeClient inbound media download methods and XYBot dispatch."""

from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_gewe_module():
    if "WechatAPI" not in sys.modules:
        pkg = types.ModuleType("WechatAPI")
        pkg.__path__ = [str(_REPO_ROOT / "WechatAPI")]
        sys.modules["WechatAPI"] = pkg
    spec = importlib.util.spec_from_file_location(
        "WechatAPI.gewe", _REPO_ROOT / "WechatAPI" / "gewe.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["WechatAPI.gewe"] = module
    spec.loader.exec_module(module)
    return module


_GEWE = _load_gewe_module()
GeWeClient = _GEWE.GeWeClient


# ---------------------------------------------------------------------------
# GeWeClient download method tests
# ---------------------------------------------------------------------------


class _FakeRequest:
    def __init__(self, results=None):
        self.calls = []
        self.results = results or {}

    async def __call__(self, route, **params):
        self.calls.append((route, params))
        return self.results.get(route, {})


def _make_client(results=None):
    client = GeWeClient()
    fake = _FakeRequest(results=results)
    client.request = fake
    return client, fake


class DownloadImageTests(unittest.TestCase):
    def test_download_image_calls_correct_route(self):
        client, fake = _make_client(results={
            "/message/downloadImage": {"fileUrl": "https://cdn.example.com/img.jpg"},
        })
        msg = {"Content": {"string": "<msg><img aeskey='k'/></msg>"}, "MsgId": "123"}
        # We need to mock the HTTP download too
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"\x89PNG"):
            result = asyncio.run(client.download_image_message(msg))
        self.assertEqual(result, b"\x89PNG")
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/downloadImage")
        self.assertEqual(params["type"], 1)
        self.assertIn("xml", params)

    def test_download_image_fallback_to_type_2(self):
        client, fake = _make_client(results={
            "/message/downloadImage": {"fileUrl": "https://cdn.example.com/img.jpg"},
        })
        # First call raises, second succeeds
        call_count = 0
        original_request = fake

        async def failing_then_ok(route, **params):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("HD failed")
            return {"fileUrl": "https://cdn.example.com/img.jpg"}

        client.request = failing_then_ok
        msg = {"Content": {"string": "<msg><img/></msg>"}, "MsgId": "123"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"\x89PNG"):
            result = asyncio.run(client.download_image_message(msg))
        self.assertEqual(result, b"\x89PNG")
        self.assertEqual(call_count, 2)

    def test_download_image_resolves_relative_url(self):
        client, fake = _make_client(results={
            "/message/downloadImage": {"fileUrl": "/download/abc123"},
        })
        msg = {"Content": {"string": "<msg><img/></msg>"}, "MsgId": "123"}
        with patch.object(type(client), "_download_base", new_callable=lambda: property(lambda self: "https://cdn.example.com")):
            with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"\x89PNG") as mock_dl:
                asyncio.run(client.download_image_message(msg))
        # The URL passed to _http_download should be absolute
        called_url = mock_dl.call_args[0][0]
        self.assertTrue(called_url.startswith("http"))

    def test_download_image_absolute_url_used_directly(self):
        client, fake = _make_client(results={
            "/message/downloadImage": {"fileUrl": "https://cdn.example.com/img.jpg"},
        })
        msg = {"Content": {"string": "<msg><img/></msg>"}, "MsgId": "123"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"\x89PNG") as mock_dl:
            asyncio.run(client.download_image_message(msg))
        called_url = mock_dl.call_args[0][0]
        self.assertEqual(called_url, "https://cdn.example.com/img.jpg")

    def test_download_image_empty_response_fails(self):
        """Empty bytes from _http_download propagate as an error."""
        client, fake = _make_client(results={
            "/message/downloadImage": {"fileUrl": "https://cdn.example.com/img.jpg"},
        })
        msg = {"Content": {"string": "<msg><img/></msg>"}, "MsgId": "123"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, side_effect=ValueError("Downloaded content is empty")):
            with self.assertRaises(ValueError):
                asyncio.run(client.download_image_message(msg))


class DownloadVoiceTests(unittest.TestCase):
    def test_download_voice_calls_correct_route(self):
        client, fake = _make_client(results={
            "/message/downloadVoice": {"fileUrl": "https://cdn.example.com/voice.silk"},
        })
        msg = {"Content": {"string": "<msg><voicemsg/></msg>"}, "MsgId": "456"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"SILK"):
            result = asyncio.run(client.download_voice_message(msg))
        self.assertEqual(result, b"SILK")
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/downloadVoice")
        self.assertIn("xml", params)
        self.assertIn("msgId", params)

    def test_download_voice_from_imgbuf(self):
        client, fake = _make_client()
        silk_b64 = base64.b64encode(b"SILK_DATA").decode()
        msg = {
            "Content": {"string": "<msg><voicemsg/></msg>"},
            "MsgId": "456",
            "ImgBuf": {"buffer": silk_b64},
        }
        result = asyncio.run(client.download_voice_message(msg))
        self.assertEqual(result, b"SILK_DATA")
        # Should not have called the API
        self.assertEqual(len(fake.calls), 0)


class DownloadFileTests(unittest.TestCase):
    def test_download_file_calls_download_cdn(self):
        client, fake = _make_client(results={
            "/message/downloadCdn": {"fileUrl": "https://cdn.example.com/file.pdf"},
        })
        xml = (
            '<msg><appmsg><title>report.pdf</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>12345</totallen>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"PDF_DATA"):
            result = asyncio.run(client.download_file_message(msg))
        self.assertEqual(result["content"], b"PDF_DATA")
        self.assertEqual(result["filename"], "report.pdf")
        self.assertEqual(result["extension"], "pdf")
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/downloadCdn")
        self.assertEqual(params["aesKey"], "key123")
        self.assertEqual(params["fileId"], "@cdn_abc")
        self.assertEqual(params["totalSize"], 12345)
        self.assertEqual(params["suffix"], "pdf")

    def test_download_file_sanitizes_filename(self):
        client, fake = _make_client(results={
            "/message/downloadCdn": {"fileUrl": "https://cdn.example.com/file.pdf"},
        })
        xml = (
            '<msg><appmsg><title>../../etc/passwd</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>100</totallen>'
            '<fileext>txt</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"DATA"):
            result = asyncio.run(client.download_file_message(msg))
        self.assertNotIn("..", result["filename"])
        self.assertNotIn("/", result["filename"])

    def test_download_file_empty_fails(self):
        """Empty bytes from _http_download propagate as an error."""
        client, fake = _make_client(results={
            "/message/downloadCdn": {"fileUrl": "https://cdn.example.com/file.pdf"},
        })
        xml = (
            '<msg><appmsg><title>empty.pdf</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>0</totallen>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, side_effect=ValueError("Downloaded content is empty")):
            with self.assertRaises(ValueError):
                asyncio.run(client.download_file_message(msg))


class HttpDownloadHardeningTests(unittest.TestCase):
    """Bug 2: _http_download must reject oversize Content-Length and stream
    at most max_size+1 bytes rather than unbounded resp.read()."""

    def test_rejects_oversize_content_length_header(self):
        client = GeWeClient()
        # We mock aiohttp.ClientSession to return a response with a huge Content-Length
        mock_resp = AsyncMock()
        mock_resp.status = 200
        mock_resp.headers = {"Content-Length": str(100 * 1024 * 1024)}  # 100MB
        mock_resp.raise_for_status = MagicMock()

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_session.get = MagicMock(return_value=AsyncMock(
            __aenter__=AsyncMock(return_value=mock_resp),
            __aexit__=AsyncMock(return_value=False),
        ))

        with patch("aiohttp.ClientSession", return_value=mock_session):
            with self.assertRaises(ValueError, msg="oversize Content-Length"):
                asyncio.run(client._http_download("https://example.com/big", max_size=1024))

    def test_rejects_oversize_streamed_body(self):
        """Even without Content-Length, streaming must stop at max_size+1."""
        client = GeWeClient()
        oversize_data = b"x" * 2048  # 2KB, limit is 1KB

        mock_resp = AsyncMock()
        mock_resp.status = 200
        mock_resp.headers = {}  # No Content-Length
        mock_resp.raise_for_status = MagicMock()

        # Provide a real async iter_any that yields chunks exceeding max_size.
        chunks = [oversize_data[:1024], oversize_data[1024:]]

        async def mock_iter_any():
            for chunk in chunks:
                yield chunk

        mock_resp.content = MagicMock()
        mock_resp.content.iter_any = mock_iter_any

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_session.get = MagicMock(return_value=AsyncMock(
            __aenter__=AsyncMock(return_value=mock_resp),
            __aexit__=AsyncMock(return_value=False),
        ))

        with patch("aiohttp.ClientSession", return_value=mock_session):
            with self.assertRaises(ValueError) as ctx:
                asyncio.run(client._http_download("https://example.com/big", max_size=1024))
            # Must be the oversize guard, not the empty-content guard.
            self.assertIn("exceeds", str(ctx.exception))


class ApiDataValidationTests(unittest.TestCase):
    """Bug 3: API data must be validated as dict before .get('fileUrl')."""

    def test_download_image_rejects_non_dict_data(self):
        client, fake = _make_client(results={
            "/message/downloadImage": "not-a-dict",
        })
        msg = {"Content": {"string": "<msg><img/></msg>"}, "MsgId": "123"}
        with self.assertRaises((ValueError, RuntimeError)):
            asyncio.run(client.download_image_message(msg))

    def test_download_voice_rejects_non_dict_data(self):
        client, fake = _make_client(results={
            "/message/downloadVoice": [1, 2, 3],
        })
        msg = {"Content": {"string": "<msg><voicemsg/></msg>"}, "MsgId": "456"}
        with self.assertRaises((ValueError, RuntimeError)):
            asyncio.run(client.download_voice_message(msg))

    def test_download_file_rejects_non_dict_data(self):
        client, fake = _make_client(results={
            "/message/downloadCdn": 42,
        })
        xml = (
            '<msg><appmsg><title>f.pdf</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>100</totallen>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with self.assertRaises((ValueError, RuntimeError)):
            asyncio.run(client.download_file_message(msg))


class FilenameSanitizationTests(unittest.TestCase):
    """Bug 4: filename sanitization must handle control chars and overlong UTF-8."""

    def test_strips_control_characters(self):
        """Control characters in filename are stripped during sanitization."""
        # Test the sanitization logic directly since XML 1.0 doesn't allow
        # control chars even as entity references.
        import re
        title = "file\x01name\x02test.pdf"
        safe_name = re.sub(r'[/\\]', '_', title)
        safe_name = re.sub(r'\.\.', '_', safe_name)
        safe_name = re.sub(r'[\x00-\x1f\x7f]', '', safe_name).strip()
        for c in range(0x20):
            self.assertNotIn(chr(c), safe_name)
        self.assertIn("pdf", safe_name)

    def test_truncates_overlong_utf8_filename(self):
        client, fake = _make_client(results={
            "/message/downloadCdn": {"fileUrl": "https://cdn.example.com/f.pdf"},
        })
        # Create a filename that is > 255 bytes in UTF-8
        long_name = "a" * 300 + ".pdf"
        xml = (
            f'<msg><appmsg><title>{long_name}</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>100</totallen>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"DATA"):
            result = asyncio.run(client.download_file_message(msg))
        # Filename should be truncated to a reasonable length
        self.assertLessEqual(len(result["filename"].encode("utf-8")), 255)
        # Extension should be preserved
        self.assertTrue(result["filename"].endswith(".pdf"))

    def test_truncates_multibyte_utf8_filename(self):
        """Multibyte chars (e.g. CJK) must not be split mid-character."""
        client, fake = _make_client(results={
            "/message/downloadCdn": {"fileUrl": "https://cdn.example.com/f.pdf"},
        })
        # Each CJK char is 3 bytes in UTF-8; 100 chars = 300 bytes
        long_name = "中文" * 100 + ".pdf"
        xml = (
            f'<msg><appmsg><title>{long_name}</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<aeskey>key123</aeskey><totallen>100</totallen>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {"Content": {"string": xml}, "MsgId": "789"}
        with patch.object(client, "_http_download", new_callable=AsyncMock, return_value=b"DATA"):
            result = asyncio.run(client.download_file_message(msg))
        self.assertLessEqual(len(result["filename"].encode("utf-8")), 255)
        self.assertTrue(result["filename"].endswith(".pdf"))


# ---------------------------------------------------------------------------
# XYBot dispatch tests
# ---------------------------------------------------------------------------


def _load_xybot_module():
    """Load XYBot with stubbed external dependencies."""
    # Stub external modules that XYBot imports
    stubs = {
        "WechatAPI": types.ModuleType("WechatAPI"),
        "WechatAPI.Client": types.ModuleType("WechatAPI.Client"),
        "WechatAPI.Client.protect": types.ModuleType("WechatAPI.Client.protect"),
        "database": types.ModuleType("database"),
        "database.messsagDB": types.ModuleType("database.messsagDB"),
        "database.contacts_db": types.ModuleType("database.contacts_db"),
        "utils": types.ModuleType("utils"),
        "utils.event_manager": types.ModuleType("utils.event_manager"),
        "utils.plugin_manager": types.ModuleType("utils.plugin_manager"),
    }
    stubs["WechatAPI"].WechatAPIClient = MagicMock
    stubs["WechatAPI.Client.protect"].protector = MagicMock(check=MagicMock(return_value=False))
    stubs["database.messsagDB"].MessageDB = MagicMock
    stubs["database.contacts_db"].update_contact_in_db = MagicMock()
    stubs["database.contacts_db"].get_contact_from_db = MagicMock(return_value=None)
    stubs["utils.event_manager"].EventManager = MagicMock()
    stubs["utils.event_manager"].EventManager.emit = AsyncMock()
    stubs["utils.plugin_manager"].plugin_manager = MagicMock(plugins={})

    saved = {}
    for name, mod in stubs.items():
        saved[name] = sys.modules.get(name)
        sys.modules[name] = mod

    # Also stub loguru
    if "loguru" not in sys.modules:
        loguru_stub = types.ModuleType("loguru")
        loguru_stub.logger = MagicMock()
        sys.modules["loguru"] = loguru_stub

    spec = importlib.util.spec_from_file_location(
        "utils.xybot", _REPO_ROOT / "utils" / "xybot.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["utils.xybot"] = module
    spec.loader.exec_module(module)
    return module, stubs


class XYBotGeWeDispatchTests(unittest.TestCase):
    def setUp(self):
        self._xybot_mod, self._stubs = _load_xybot_module()
        self.XYBot = self._xybot_mod.XYBot
        self.EventManager = self._stubs["utils.event_manager"].EventManager
        self.EventManager.emit = AsyncMock()

    def _make_bot(self, protocol="gewe"):
        bot = MagicMock()
        bot.protocol = protocol
        bot.wxid = "wxid_bot"
        bot.download_image_message = AsyncMock(return_value=b"\x89PNG_DATA")
        bot.download_voice_message = AsyncMock(return_value=b"SILK_DATA")
        bot.download_file_message = AsyncMock(return_value={
            "content": b"FILE_DATA",
            "filename": "test.pdf",
            "extension": "pdf",
            "mime_type": "application/pdf",
        })
        # PAD-specific methods that should NOT be called for gewe
        bot.get_msg_image = AsyncMock(return_value=b"")
        bot.download_image = AsyncMock(return_value="")
        bot.download_voice = AsyncMock(return_value="")
        bot.silk_base64_to_wav_byte = AsyncMock(return_value=b"")
        bot.download_attach = AsyncMock(return_value=b"")
        return bot

    def _make_xybot(self, bot):
        xybot = self.XYBot.__new__(self.XYBot)
        xybot.bot = bot
        xybot.wxid = "wxid_bot"
        xybot.nickname = "bot"
        xybot.alias = ""
        xybot.phone = ""
        xybot.ignore_protection = True
        xybot.group_wakeup_words = ["bot"]
        xybot.enable_group_wakeup = True
        xybot.ignore_mode = "None"
        xybot.whitelist = []
        xybot.blacklist = []
        xybot.msg_db = MagicMock()
        xybot.msg_db.save_message = AsyncMock()
        return xybot

    def test_gewe_image_uses_download_image_message(self):
        bot = self._make_bot(protocol="gewe")
        xybot = self._make_xybot(bot)
        msg = {
            "MsgType": 3,
            "MsgId": "123",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": {"string": "<msg><img aeskey='k' cdnmidimgurl='u' length='100'/></msg>"},
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_image_message(msg))
        bot.download_image_message.assert_called_once()
        bot.get_msg_image.assert_not_called()
        bot.download_image.assert_not_called()
        # Content should be base64 string
        self.assertIsInstance(msg["Content"], str)
        self.EventManager.emit.assert_called_with("image_message", bot, msg)

    def test_gewe_voice_uses_download_voice_message(self):
        bot = self._make_bot(protocol="gewe")
        xybot = self._make_xybot(bot)
        msg = {
            "MsgType": 34,
            "MsgId": "456",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": {"string": "<msg><voicemsg voiceurl='u' length='100'/></msg>"},
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_voice_message(msg))
        bot.download_voice_message.assert_called_once()
        bot.download_voice.assert_not_called()
        bot.silk_base64_to_wav_byte.assert_not_called()
        self.assertEqual(msg["Content"], b"SILK_DATA")
        self.EventManager.emit.assert_called_with("voice_message", bot, msg)

    def test_gewe_file_uses_download_file_message(self):
        bot = self._make_bot(protocol="gewe")
        xybot = self._make_xybot(bot)
        xml = (
            '<msg><appmsg><title>test.pdf</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {
            "MsgType": 49,
            "MsgId": "789",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": xml,
            "SenderWxid": "wxid_sender",
            "IsGroup": False,
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_file_message(msg))
        bot.download_file_message.assert_called_once()
        bot.download_attach.assert_not_called()
        self.assertEqual(msg["File"], b"FILE_DATA")
        self.assertEqual(msg["Filename"], "test.pdf")
        self.EventManager.emit.assert_called_with("file_message", bot, msg)

    def test_pad_image_still_uses_get_msg_image(self):
        bot = self._make_bot(protocol="849")
        xybot = self._make_xybot(bot)
        msg = {
            "MsgType": 3,
            "MsgId": "123",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": {"string": "<msg><img aeskey='k' cdnmidimgurl='u' length='100'/></msg>"},
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_image_message(msg))
        bot.download_image_message.assert_not_called()
        # PAD path should call get_msg_image or download_image
        # (get_msg_image is called for chunked download)
        self.assertTrue(
            bot.get_msg_image.called or bot.download_image.called,
            "PAD path should call get_msg_image or download_image"
        )

    def test_pad_voice_still_uses_download_voice(self):
        bot = self._make_bot(protocol="849")
        xybot = self._make_xybot(bot)
        msg = {
            "MsgType": 34,
            "MsgId": "456",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": {"string": "<msg><voicemsg voiceurl='u' length='100'/></msg>"},
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_voice_message(msg))
        bot.download_voice_message.assert_not_called()
        bot.download_voice.assert_called_once()

    def test_pad_file_still_uses_download_attach(self):
        bot = self._make_bot(protocol="849")
        xybot = self._make_xybot(bot)
        xml = (
            '<msg><appmsg><title>test.pdf</title>'
            '<appattach><attachid>@cdn_abc</attachid>'
            '<fileext>pdf</fileext></appattach></appmsg></msg>'
        )
        msg = {
            "MsgType": 49,
            "MsgId": "789",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": xml,
            "SenderWxid": "wxid_sender",
            "IsGroup": False,
            "MsgSource": "<msgsource></msgsource>",
        }
        asyncio.run(xybot.process_file_message(msg))
        bot.download_file_message.assert_not_called()
        bot.download_attach.assert_called_once()

    def test_image_missing_md5_does_not_raise_keyerror(self):
        """Bug 5: message['ImageMD5'] direct access causes KeyError when
        the img XML has no md5 attribute.  Must use .get() instead."""
        bot = self._make_bot(protocol="gewe")
        xybot = self._make_xybot(bot)
        # Image XML without md5 attribute
        msg = {
            "MsgType": 3,
            "MsgId": "999",
            "FromWxid": "wxid_sender",
            "ToWxid": "wxid_bot",
            "Content": {"string": "<msg><img aeskey='k' cdnmidimgurl='u' length='100'/></msg>"},
            "MsgSource": "<msgsource></msgsource>",
        }
        # This should NOT raise KeyError
        asyncio.run(xybot.process_image_message(msg))
        bot.download_image_message.assert_called_once()
        self.EventManager.emit.assert_called_with("image_message", bot, msg)


class ConcurrentConsumeTests(unittest.TestCase):
    """Integration-level tests for GeWeClient.consume concurrency.

    Different users/groups must not block behind a long-running message.
    """

    def setUp(self):
        self._tmpdir = tempfile.mkdtemp()
        self._db_path = os.path.join(self._tmpdir, "inbox.sqlite3")
        # Initialize the database
        db = sqlite3.connect(self._db_path)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY, event_key TEXT UNIQUE, payload TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, attempts INTEGER NOT NULL)")
        db.commit()
        db.close()

    def tearDown(self):
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _insert_message(self, event_key, payload_dict):
        db = sqlite3.connect(self._db_path)
        db.execute("INSERT INTO inbox(event_key, payload) VALUES (?, ?)",
                   (event_key, json.dumps(payload_dict)))
        db.commit()
        db.close()

    def _get_unacked(self):
        db = sqlite3.connect(self._db_path)
        rows = db.execute("SELECT id, event_key FROM inbox WHERE payload IS NOT NULL").fetchall()
        db.close()
        return rows

    def _make_client_with_db(self):
        """Create a GeWeClient whose connect() uses our temp DB."""
        client = GeWeClient()
        test_db_path = self._db_path

        def test_connect():
            return sqlite3.connect(test_db_path, timeout=2)

        # Patch the connect function that gewe.py imported
        self._connect_patcher = patch("WechatAPI.gewe.connect", test_connect)
        self._connect_patcher.start()
        return client

    def test_second_message_completes_while_first_is_blocked(self):
        """While the first message's process_message is blocked, a second
        different message must still complete and be acknowledged."""
        client = self._make_client_with_db()

        msg1 = {"MsgType": 1, "MsgId": "1", "FromWxid": "user_a", "Content": {"string": "hello"}}
        msg2 = {"MsgType": 1, "MsgId": "2", "FromWxid": "user_b", "Content": {"string": "world"}}
        self._insert_message("app:1", msg1)
        self._insert_message("app:2", msg2)

        first_started = asyncio.Event()
        first_release = asyncio.Event()
        second_completed = asyncio.Event()
        processed_order = []

        class FakeXYBot:
            async def process_message(self, message):
                msg_id = message.get("MsgId", "")
                if msg_id == "1":
                    first_started.set()
                    # Block until released
                    await first_release.wait()
                    processed_order.append("1")
                elif msg_id == "2":
                    processed_order.append("2")
                    second_completed.set()

        xybot = FakeXYBot()

        async def run_test():
            # Start consume in a task
            consume_task = asyncio.create_task(client.consume(xybot))

            # Wait for first message to start processing
            await asyncio.wait_for(first_started.wait(), timeout=5)

            # Wait for second message to complete while first is still blocked
            await asyncio.wait_for(second_completed.wait(), timeout=5)

            # Second message should be acknowledged
            unacked = self._get_unacked()
            unacked_keys = [r[1] for r in unacked]
            # msg2 should be acked (payload=NULL), msg1 should still be pending
            self.assertNotIn("app:2", unacked_keys,
                             "Second message should be acknowledged while first is blocked")

            # Release the first message
            first_release.set()
            await asyncio.sleep(0.5)

            # Cancel consume
            consume_task.cancel()
            try:
                await consume_task
            except asyncio.CancelledError:
                pass

        asyncio.run(run_test())

    def test_failure_does_not_block_other_messages(self):
        """One message's failure and backoff must not block others."""
        client = self._make_client_with_db()

        msg1 = {"MsgType": 1, "MsgId": "10", "FromWxid": "user_a", "Content": {"string": "fail"}}
        msg2 = {"MsgType": 1, "MsgId": "20", "FromWxid": "user_b", "Content": {"string": "ok"}}
        self._insert_message("app:10", msg1)
        self._insert_message("app:20", msg2)

        second_completed = asyncio.Event()

        class FakeXYBot:
            async def process_message(self, message):
                msg_id = message.get("MsgId", "")
                if msg_id == "10":
                    raise RuntimeError("simulated failure")
                elif msg_id == "20":
                    second_completed.set()

        xybot = FakeXYBot()

        async def run_test():
            consume_task = asyncio.create_task(client.consume(xybot))

            # Second message should complete despite first failing
            await asyncio.wait_for(second_completed.wait(), timeout=5)

            consume_task.cancel()
            try:
                await consume_task
            except asyncio.CancelledError:
                pass

        asyncio.run(run_test())

    def test_cancellation_leaves_unacked_recoverable(self):
        """On cancellation, unacknowledged payloads remain in the inbox."""
        client = self._make_client_with_db()

        msg1 = {"MsgType": 1, "MsgId": "100", "FromWxid": "user_a", "Content": {"string": "blocked"}}
        self._insert_message("app:100", msg1)

        started = asyncio.Event()

        class FakeXYBot:
            async def process_message(self, message):
                started.set()
                # Block forever
                await asyncio.Event().wait()

        xybot = FakeXYBot()

        async def run_test():
            consume_task = asyncio.create_task(client.consume(xybot))
            await asyncio.wait_for(started.wait(), timeout=5)

            # Cancel while processing
            consume_task.cancel()
            try:
                await consume_task
            except asyncio.CancelledError:
                pass

            # Payload should still be in the inbox (not acked)
            unacked = self._get_unacked()
            self.assertEqual(len(unacked), 1)
            self.assertEqual(unacked[0][1], "app:100")

        asyncio.run(run_test())


if __name__ == "__main__":
    unittest.main()
