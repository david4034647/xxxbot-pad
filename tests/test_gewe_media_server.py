"""Unit tests for the GeWe temporary media store and receiver GET handler.

These tests are independent of network and live credentials.  They use a
``tempfile.TemporaryDirectory`` for the media root and exercise the HTTP
handler either directly or through a loopback ``ThreadingHTTPServer``.
"""

from __future__ import annotations

import http.client
import importlib.util
import io
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Module loading helpers
# ---------------------------------------------------------------------------


def _load_deploy_module(name: str, filename: str):
    """Load a module from ``deploy/gewe`` without importing the package."""
    full_name = f"deploy.gewe.{name}"
    if "deploy" not in sys.modules:
        pkg = types.ModuleType("deploy")
        pkg.__path__ = [str(_REPO_ROOT / "deploy")]
        sys.modules["deploy"] = pkg
    if "deploy.gewe" not in sys.modules:
        sub = types.ModuleType("deploy.gewe")
        sub.__path__ = [str(_REPO_ROOT / "deploy" / "gewe")]
        sys.modules["deploy.gewe"] = sub
    spec = importlib.util.spec_from_file_location(
        full_name, _REPO_ROOT / "deploy" / "gewe" / filename
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[full_name] = module
    spec.loader.exec_module(module)
    return module


media_store = _load_deploy_module("media_store", "media_store.py")
TemporaryMediaStore = media_store.TemporaryMediaStore


# ---------------------------------------------------------------------------
# TemporaryMediaStore tests
# ---------------------------------------------------------------------------


class MediaStorePutTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )

    def tearDown(self):
        self._tmp.cleanup()

    def test_put_returns_url_with_expected_shape(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        self.assertTrue(record.url.startswith("https://public.example.com/media/cb-secret/"))
        self.assertTrue(record.token)
        self.assertEqual(record.size, 5)
        self.assertEqual(record.content_type, "text/plain")
        self.assertEqual(record.filename, "a.txt")

    def test_put_writes_file_under_root(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        path = self.root / record.token
        self.assertTrue(path.exists())
        self.assertEqual(path.read_bytes(), b"hello")

    def test_put_rejects_empty_filename(self):
        with self.assertRaises(ValueError):
            self.store.put(b"hello", filename="", content_type="text/plain")

    def test_put_rejects_path_traversal_filename(self):
        for bad in ("../etc/passwd", "a/b.txt", "/abs/path", "..", "a\\b"):
            with self.assertRaises(ValueError, msg=bad):
                self.store.put(b"hello", filename=bad, content_type="text/plain")

    def test_put_rejects_oversize(self):
        with self.assertRaises(ValueError):
            self.store.put(b"x" * 2000, filename="a.bin", content_type="application/octet-stream")

    def test_put_rejects_negative_max_bytes_config(self):
        with self.assertRaises(ValueError):
            TemporaryMediaStore(
                root=self.root,
                public_base_url="https://public.example.com",
                callback_key="cb-secret",
                ttl_seconds=60,
                max_bytes=-1,
            )

    def test_put_sanitizes_filename_for_metadata(self):
        record = self.store.put(b"hello", filename="réport final.pdf", content_type="application/pdf")
        # Sanitized filename should be safe ASCII without spaces.
        self.assertNotIn(" ", record.filename)
        self.assertTrue(record.filename.endswith(".pdf"))

    def test_put_tokens_are_unique(self):
        a = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        b = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        self.assertNotEqual(a.token, b.token)

    def test_put_uses_url_callback_when_provided(self):
        def callback(token):
            return f"https://cb.example.com/m/{token}"

        store = TemporaryMediaStore(
            root=self.root,
            url_callback=callback,
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        record = store.put(b"hello", filename="a.txt", content_type="text/plain")
        self.assertEqual(record.url, f"https://cb.example.com/m/{record.token}")


class MediaStoreResolveTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )

    def tearDown(self):
        self._tmp.cleanup()

    def test_resolve_returns_bytes_and_metadata(self):
        record = self.store.put(b"hello world", filename="a.txt", content_type="text/plain")
        item = self.store.resolve(record.token)
        self.assertIsNotNone(item)
        self.assertEqual(item.data, b"hello world")
        self.assertEqual(item.content_type, "text/plain")
        self.assertEqual(item.filename, "a.txt")
        self.assertEqual(item.size, 11)

    def test_resolve_unknown_token_returns_none(self):
        self.assertIsNone(self.store.resolve("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"))

    def test_resolve_invalid_token_format_returns_none(self):
        for bad in ("", "short", "../etc", "a/b", "with space", "with?query"):
            self.assertIsNone(self.store.resolve(bad), msg=bad)

    def test_resolve_expired_returns_none_and_removes_file(self):
        store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=0,
            max_bytes=1024,
        )
        record = store.put(b"hello", filename="a.txt", content_type="text/plain")
        path = self.root / record.token
        self.assertTrue(path.exists())
        # Force expiry by advancing time.
        time.sleep(0.01)
        self.assertIsNone(store.resolve(record.token))
        self.assertFalse(path.exists())

    def test_cleanup_expired_removes_only_expired_items(self):
        store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        alive = store.put(b"alive", filename="a.txt", content_type="text/plain")
        expired = store.put(b"dead", filename="b.txt", content_type="text/plain")
        # Manually backdate the expired file mtime.
        expired_path = self.root / expired.token
        old = time.time() - 3600
        os.utime(expired_path, (old, old))
        # Drop an unrelated file in the root - it must not be touched.
        unrelated = self.root / "unrelated.txt"
        unrelated.write_text("keep me")
        store.cleanup_expired()
        self.assertTrue((self.root / alive.token).exists())
        self.assertFalse(expired_path.exists())
        self.assertTrue(unrelated.exists())


# ---------------------------------------------------------------------------
# Receiver GET handler tests (loopback HTTP)
# ---------------------------------------------------------------------------


def _load_receiver_with_store(store):
    """Load ``receiver.py`` with a patched-in store factory."""
    if "inbox" not in sys.modules:
        inbox_spec = importlib.util.spec_from_file_location(
            "inbox", _REPO_ROOT / "deploy" / "gewe" / "inbox.py"
        )
        inbox = importlib.util.module_from_spec(inbox_spec)
        sys.modules["inbox"] = inbox
        inbox_spec.loader.exec_module(inbox)

    spec = importlib.util.spec_from_file_location(
        "deploy.gewe.receiver", _REPO_ROOT / "deploy" / "gewe" / "receiver.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["deploy.gewe.receiver"] = module
    spec.loader.exec_module(module)
    return module


class ReceiverGetTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.callback_key = "cb-secret"
        self.store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key=self.callback_key,
            ttl_seconds=60,
            max_bytes=1024,
        )
        self.receiver = _load_receiver_with_store(self.store)
        # Build a handler class bound to our store + callback key.
        self.HandlerClass = self.receiver.make_handler(
            store=self.store, callback_key=self.callback_key
        )
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self.HandlerClass)
        self.port = self.server.server_address[1]
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=2)
        self._tmp.cleanup()

    def _request(self, path):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", path)
            resp = conn.getresponse()
            body = resp.read()
            return resp.status, dict(resp.getheaders()), body
        finally:
            conn.close()

    def test_get_valid_media_returns_200_with_body_and_headers(self):
        record = self.store.put(b"hello world", filename="a.txt", content_type="text/plain")
        status, headers, body = self._request(f"/media/{self.callback_key}/{record.token}")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"hello world")
        self.assertEqual(headers.get("Content-Type"), "text/plain")
        self.assertEqual(headers.get("Content-Length"), str(len(b"hello world")))
        disposition = headers.get("Content-Disposition", "")
        self.assertIn("attachment", disposition)
        self.assertIn("a.txt", disposition)

    def test_get_wrong_callback_key_returns_404(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        status, _, _ = self._request(f"/media/wrong-key/{record.token}")
        self.assertEqual(status, 404)

    def test_get_unknown_token_returns_404(self):
        status, _, _ = self._request(f"/media/{self.callback_key}/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
        self.assertEqual(status, 404)

    def test_get_extra_path_segments_returns_404(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        status, _, _ = self._request(f"/media/{self.callback_key}/{record.token}/extra")
        self.assertEqual(status, 404)

    def test_get_directory_listing_returns_404(self):
        status, _, _ = self._request(f"/media/{self.callback_key}/")
        self.assertEqual(status, 404)
        status, _, _ = self._request(f"/media/{self.callback_key}")
        self.assertEqual(status, 404)

    def test_get_traversal_returns_404(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        for path in (
            f"/media/{self.callback_key}/../{record.token}",
            f"/media/{self.callback_key}/%2e%2e%2f{record.token}",
            f"/media/{self.callback_key}/..%2f..%2fetc",
        ):
            status, _, _ = self._request(path)
            self.assertEqual(status, 404, msg=path)

    def test_get_expired_returns_404(self):
        record = self.store.put(b"hello", filename="a.txt", content_type="text/plain")
        # Backdate the file mtime beyond the configured TTL.
        path = self.root / record.token
        old = time.time() - 3600
        os.utime(path, (old, old))
        status, _, _ = self._request(f"/media/{self.callback_key}/{record.token}")
        self.assertEqual(status, 404)

    def test_get_unrelated_path_returns_404(self):
        status, _, _ = self._request("/")
        self.assertEqual(status, 404)
        status, _, _ = self._request("/media")
        self.assertEqual(status, 404)
        status, _, _ = self._request("/other")
        self.assertEqual(status, 404)


if __name__ == "__main__":
    unittest.main()
