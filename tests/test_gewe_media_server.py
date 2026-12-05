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

    def test_serving_only_store_allows_construction_without_public_base_url(self):
        # Construction must succeed even when neither public_base_url nor
        # url_callback is provided; only URL generation requires them.
        store = TemporaryMediaStore(
            root=self.root,
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        self.assertIsNotNone(store)

    def test_put_without_public_base_url_raises_clear_error(self):
        """A serving-only store (no public_base_url) must raise a clear
        error when URL generation is requested via put()."""
        store = TemporaryMediaStore(
            root=self.root,
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        with self.assertRaises(RuntimeError) as ctx:
            store.put(b"hello", filename="a.txt", content_type="text/plain")
        self.assertIn("public_base_url", str(ctx.exception))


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

    def test_cleanup_expired_removes_sidecar_alongside_blob(self):
        store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        record = store.put(b"dead", filename="b.txt", content_type="text/plain")
        blob = self.root / record.token
        sidecar = self.root / (record.token + ".json")
        # Backdate both files.
        old = time.time() - 3600
        os.utime(blob, (old, old))
        if sidecar.exists():
            os.utime(sidecar, (old, old))
        store.cleanup_expired()
        self.assertFalse(blob.exists())
        self.assertFalse(sidecar.exists())


class MediaStoreCrossInstanceTests(unittest.TestCase):
    """Regression: bot and standalone receiver run in different processes
    and therefore use different store instances.  Metadata must survive
    via an on-disk sidecar so a fresh instance returns identical bytes,
    MIME type, and filename."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_resolve_through_fresh_instance_returns_identical_metadata(self):
        writer = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        record = writer.put(
            b"hello world", filename="réport final.pdf", content_type="application/pdf"
        )
        # Simulate a separate process by constructing a fresh store instance
        # over the same root.  No shared in-memory state.
        reader = TemporaryMediaStore(
            root=self.root,
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        item = reader.resolve(record.token)
        self.assertIsNotNone(item)
        self.assertEqual(item.data, b"hello world")
        self.assertEqual(item.content_type, "application/pdf")
        self.assertEqual(item.filename, record.filename)
        self.assertEqual(item.size, 11)

    def test_expired_resolve_via_fresh_instance_removes_blob_and_sidecar(self):
        writer = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        record = writer.put(b"hello", filename="a.txt", content_type="text/plain")
        blob = self.root / record.token
        sidecar = self.root / (record.token + ".json")
        old = time.time() - 3600
        os.utime(blob, (old, old))
        if sidecar.exists():
            os.utime(sidecar, (old, old))
        reader = TemporaryMediaStore(
            root=self.root,
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        self.assertIsNone(reader.resolve(record.token))
        self.assertFalse(blob.exists())
        self.assertFalse(sidecar.exists())


class MediaStoreCollisionTests(unittest.TestCase):
    """Regression: token collision handling must be atomic across processes
    and resolve must never observe a blob without its metadata sidecar."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_put_collision_does_not_overwrite_existing_blob(self):
        store = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key="cb-secret",
            ttl_seconds=60,
            max_bytes=1024,
        )
        # Pre-populate a blob at a known token to simulate a collision.
        forced_token = "A" * 32
        (self.root / forced_token).write_bytes(b"original")
        # Force the token generator to return our colliding token once.
        original_new_token = store._new_token
        calls = {"n": 0}

        def fake_new_token():
            calls["n"] += 1
            if calls["n"] == 1:
                return forced_token
            return original_new_token()

        store._new_token = fake_new_token
        # The colliding put must not clobber the existing file.  It may
        # either retry with a fresh token or raise; either way the original
        # bytes must be intact.
        try:
            record = store.put(b"attacker", filename="x.txt", content_type="text/plain")
            self.assertNotEqual(record.token, forced_token)
        except FileExistsError:
            pass
        self.assertEqual((self.root / forced_token).read_bytes(), b"original")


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


class ReceiverModuleContractTests(unittest.TestCase):
    """Regression: ``Receiver`` must remain a callable handler class that
    can be passed directly to ``ThreadingHTTPServer`` for backwards
    compatibility.  It must not be ``None``."""

    def test_receiver_symbol_is_callable(self):
        receiver = _load_receiver_with_store(None)
        self.assertTrue(callable(receiver.Receiver),
                        "receiver.Receiver must be callable, not None")

    def test_receiver_is_a_handler_class_or_factory(self):
        # Either a BaseHTTPRequestHandler subclass or a zero-arg factory
        # returning one is acceptable; both are callable.
        from http.server import BaseHTTPRequestHandler
        receiver = _load_receiver_with_store(None)
        target = receiver.Receiver
        if isinstance(target, type):
            self.assertTrue(issubclass(target, BaseHTTPRequestHandler))


class ReceiverSchedulerTests(unittest.TestCase):
    """Regression: production runner must schedule periodic cleanup of the
    media store.  The scheduler must be injectable for tests and must NOT
    start a thread merely on module import."""

    def test_module_import_does_not_start_cleanup_thread(self):
        before = {t.name for t in threading.enumerate()}
        _load_receiver_with_store(None)
        after = {t.name for t in threading.enumerate()}
        new_threads = after - before
        cleanup_threads = {n for n in new_threads if "cleanup" in n.lower() or "gewe" in n.lower()}
        self.assertEqual(cleanup_threads, set(),
                         f"module import started unexpected threads: {cleanup_threads}")

    def test_run_server_starts_cleanup_scheduler(self):
        """The runner must start a cleanup loop.  We inject a fake
        scheduler factory and assert it was invoked with the store and
        an interval."""
        receiver = _load_receiver_with_store(None)
        self.assertTrue(hasattr(receiver, "run_server"),
                        "receiver must expose a run_server() entry point")
        calls = {}

        class _FakeServer:
            def __init__(self, addr, handler):
                calls["server_addr"] = addr
                calls["server_handler"] = handler

            def serve_forever(self):
                calls["serve_forever"] = True

        class _FakeScheduler:
            def __init__(self, store, interval):
                calls["scheduler_store"] = store
                calls["scheduler_interval"] = interval

            def start(self):
                calls["scheduler_started"] = True

            def stop(self):
                calls["scheduler_stopped"] = True

        class _FakeStore:
            pass

        fake_store = _FakeStore()
        try:
            receiver.run_server(
                host="127.0.0.1",
                port=0,
                store=fake_store,
                callback_key="cb-secret",
                server_class=_FakeServer,
                scheduler_class=_FakeScheduler,
                cleanup_interval=123,
            )
        except Exception:
            # The fake server returns immediately; that's fine.
            pass
        self.assertTrue(calls.get("scheduler_started"),
                        f"run_server did not start the cleanup scheduler: {calls}")
        self.assertIs(calls.get("scheduler_store"), fake_store)
        self.assertEqual(calls.get("scheduler_interval"), 123)


class ReceiverServingOnlyTests(unittest.TestCase):
    """Regression: GET serving must NOT require /run/gewe/public_base_url.
    A serving-only store (no public_base_url) must still serve bytes for
    an existing object."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.callback_key = "cb-secret"
        # Writer has a public_base_url so it can produce URLs.
        writer = TemporaryMediaStore(
            root=self.root,
            public_base_url="https://public.example.com",
            callback_key=self.callback_key,
            ttl_seconds=60,
            max_bytes=1024,
        )
        self.record = writer.put(b"hello world", filename="a.txt", content_type="text/plain")
        # Reader/serving store has NO public_base_url.
        self.serving_store = TemporaryMediaStore(
            root=self.root,
            callback_key=self.callback_key,
            ttl_seconds=60,
            max_bytes=1024,
        )
        self.receiver = _load_receiver_with_store(self.serving_store)
        self.HandlerClass = self.receiver.make_handler(
            store=self.serving_store, callback_key=self.callback_key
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

    def test_get_serves_bytes_without_public_base_url(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", f"/media/{self.callback_key}/{self.record.token}")
            resp = conn.getresponse()
            body = resp.read()
            self.assertEqual(resp.status, 200)
            self.assertEqual(body, b"hello world")
            self.assertEqual(resp.getheader("Content-Type"), "text/plain")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
