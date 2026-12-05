"""Unit tests for WechatAPI.gewe.GeWeClient outbound media methods.

These tests are independent of network and live credentials.  They use an
async fake ``request`` recorder injected into the client to capture the
route and parameters that would otherwise be sent to the GeWe HTTP API.
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
import unittest
from pathlib import Path

# ``WechatAPI/__init__.py`` pulls in a native binary that is unavailable in
# unit-test environments.  Load ``gewe.py`` directly as a stand-alone module
# while still satisfying its ``deploy.gewe.inbox`` import.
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


class _FakeRequest:
    """Replacement for ``GeWeClient.request`` that records calls."""

    def __init__(self, result=None):
        self.calls: list[tuple[str, dict]] = []
        self.result = result if result is not None else {"msgId": 1, "createTime": 2, "newMsgId": 3}

    async def __call__(self, route, **params):
        self.calls.append((route, params))
        return self.result


def _make_client(result=None):
    client = GeWeClient()
    fake = _FakeRequest(result=result)
    client.request = fake  # type: ignore[assignment]
    return client, fake


class SendImageTests(unittest.TestCase):
    def test_send_image_message_posts_to_post_image_route(self):
        client, fake = _make_client()
        asyncio.run(client.send_image_message("wxid_target", "https://cdn.example.com/a.png"))
        self.assertEqual(len(fake.calls), 1)
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/postImage")
        self.assertEqual(params, {"toWxid": "wxid_target", "imgUrl": "https://cdn.example.com/a.png"})

    def test_send_image_message_returns_request_data(self):
        client, _ = _make_client(result={"msgId": 42, "createTime": 7, "newMsgId": 99})
        result = asyncio.run(client.send_image_message("wxid_target", "https://cdn.example.com/a.png"))
        self.assertEqual(result, {"msgId": 42, "createTime": 7, "newMsgId": 99})

    def test_send_image_message_rejects_empty_recipient(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_image_message("", "https://cdn.example.com/a.png"))
        self.assertEqual(fake.calls, [])

    def test_send_image_message_rejects_non_http_url(self):
        client, fake = _make_client()
        for bad in ("", "not-a-url", "file:///etc/passwd", "ftp://example.com/x"):
            with self.assertRaises(ValueError, msg=bad):
                asyncio.run(client.send_image_message("wxid_target", bad))
        self.assertEqual(fake.calls, [])

    def test_send_image_message_rejects_http_url_with_missing_host(self):
        client, fake = _make_client()
        for bad in ("http://", "https://", "http:///path", "https:///path"):
            with self.assertRaises(ValueError, msg=bad):
                asyncio.run(client.send_image_message("wxid_target", bad))
        self.assertEqual(fake.calls, [])

    def test_send_image_message_error_does_not_leak_signed_url(self):
        client, _ = _make_client()
        signed = "https://cdn.example.com/a.png?sig=SECRET_TOKEN_ABC&x=1"
        try:
            asyncio.run(client.send_image_message("", signed))
        except ValueError as exc:
            self.assertNotIn("SECRET_TOKEN_ABC", str(exc))
            self.assertNotIn("sig=", str(exc))
        else:
            self.fail("expected ValueError")


class SendFileTests(unittest.TestCase):
    def test_send_file_message_posts_to_post_file_route(self):
        client, fake = _make_client()
        asyncio.run(client.send_file_message("wxid_target", "https://cdn.example.com/f.pdf", "report.pdf"))
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/postFile")
        self.assertEqual(params, {
            "toWxid": "wxid_target",
            "fileUrl": "https://cdn.example.com/f.pdf",
            "fileName": "report.pdf",
        })

    def test_send_file_message_rejects_empty_file_name(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_file_message("wxid_target", "https://cdn.example.com/f.pdf", ""))
        self.assertEqual(fake.calls, [])

    def test_send_file_message_rejects_non_http_url(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_file_message("wxid_target", "file:///etc/passwd", "report.pdf"))
        self.assertEqual(fake.calls, [])


class SendVoiceTests(unittest.TestCase):
    def test_send_voice_message_posts_to_post_voice_route(self):
        client, fake = _make_client()
        asyncio.run(client.send_voice_message("wxid_target", "https://cdn.example.com/v.amr", 1500))
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/postVoice")
        self.assertEqual(params, {
            "toWxid": "wxid_target",
            "voiceUrl": "https://cdn.example.com/v.amr",
            "voiceDuration": 1500,
        })
        self.assertIsInstance(params["voiceDuration"], int)

    def test_send_voice_message_rejects_negative_duration(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_voice_message("wxid_target", "https://cdn.example.com/v.amr", -1))
        self.assertEqual(fake.calls, [])

    def test_send_voice_message_rejects_bool_duration(self):
        client, fake = _make_client()
        for bad in (True, False):
            with self.assertRaises(ValueError, msg=repr(bad)):
                asyncio.run(client.send_voice_message("wxid_target", "https://cdn.example.com/v.amr", bad))
        self.assertEqual(fake.calls, [])

    def test_send_voice_message_rejects_non_int_duration(self):
        client, fake = _make_client()
        for bad in ("1500", 1.5, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                asyncio.run(client.send_voice_message("wxid_target", "https://cdn.example.com/v.amr", bad))
        self.assertEqual(fake.calls, [])

    def test_send_voice_message_rejects_non_http_url(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_voice_message("wxid_target", "not-a-url", 1500))
        self.assertEqual(fake.calls, [])


class SendLinkTests(unittest.TestCase):
    def test_send_link_message_posts_to_post_link_route(self):
        client, fake = _make_client()
        asyncio.run(client.send_link_message(
            "wxid_target",
            url="https://example.com/article",
            title="Title",
            description="Desc",
            thumb_url="https://cdn.example.com/t.png",
        ))
        route, params = fake.calls[0]
        self.assertEqual(route, "/message/postLink")
        self.assertEqual(params, {
            "toWxid": "wxid_target",
            "title": "Title",
            "desc": "Desc",
            "linkUrl": "https://example.com/article",
            "thumbUrl": "https://cdn.example.com/t.png",
        })

    def test_send_link_message_optional_fields_default_to_empty(self):
        client, fake = _make_client()
        asyncio.run(client.send_link_message("wxid_target", url="https://example.com/a"))
        _, params = fake.calls[0]
        self.assertEqual(params["title"], "")
        self.assertEqual(params["desc"], "")
        self.assertEqual(params["thumbUrl"], "")

    def test_send_link_message_rejects_empty_url(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_link_message("wxid_target", url=""))
        self.assertEqual(fake.calls, [])

    def test_send_link_message_rejects_non_http_url(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_link_message("wxid_target", url="javascript:alert(1)"))
        self.assertEqual(fake.calls, [])

    def test_send_link_message_rejects_empty_recipient(self):
        client, fake = _make_client()
        with self.assertRaises(ValueError):
            asyncio.run(client.send_link_message("", url="https://example.com/a"))
        self.assertEqual(fake.calls, [])


if __name__ == "__main__":
    unittest.main()
