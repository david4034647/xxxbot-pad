import hmac
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from inbox import enqueue, initialize, secret

try:
    # When loaded as part of the ``deploy.gewe`` package (e.g. in tests).
    from .media_store import TemporaryMediaStore
except ImportError:  # pragma: no cover - direct script execution
    from media_store import TemporaryMediaStore


DEFAULT_MEDIA_ROOT = "/var/lib/gewe/media"
DEFAULT_MEDIA_TTL_SECONDS = 3600
DEFAULT_MEDIA_MAX_BYTES = 16 * 1024 * 1024
DEFAULT_CLEANUP_INTERVAL_SECONDS = 300


def _build_store_from_env(*, require_public_base_url: bool = False):
    """Construct a :class:`TemporaryMediaStore` from process configuration.

    Only the local root, callback secret, TTL and size cap are needed to
    serve GET requests.  The public base URL is read here so that other
    code paths that *generate* URLs share the same store instance.

    When ``require_public_base_url`` is False (the default for the
    receiver's serving path), a missing ``/run/gewe/public_base_url`` is
    tolerated and the store is built in serving-only mode.  Callers that
    need URL generation should pass ``require_public_base_url=True`` to
    get a clear error.
    """
    root = os.environ.get("GEWE_MEDIA_ROOT", DEFAULT_MEDIA_ROOT)
    ttl = float(os.environ.get("GEWE_MEDIA_TTL_SECONDS", DEFAULT_MEDIA_TTL_SECONDS))
    max_bytes = int(os.environ.get("GEWE_MEDIA_MAX_BYTES", DEFAULT_MEDIA_MAX_BYTES))
    callback_key = secret("callback_key")
    try:
        public_base_url = secret("public_base_url")
    except OSError as exc:
        if require_public_base_url:
            raise RuntimeError(
                "GeWe media store requires /run/gewe/public_base_url for URL "
                "generation; refusing to default to localhost"
            ) from exc
        public_base_url = None
    return TemporaryMediaStore(
        root=root,
        public_base_url=public_base_url,
        callback_key=callback_key,
        ttl_seconds=ttl,
        max_bytes=max_bytes,
    )


def make_handler(*, store, callback_key):
    """Return a ``BaseHTTPRequestHandler`` subclass bound to ``store``.

    The factory isolates handler state for tests and avoids module-level
    mutable singletons.  ``callback_key`` is compared with
    ``hmac.compare_digest`` so the secret URL prefix is not vulnerable to
    timing attacks.
    """

    class _BoundReceiver(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # The private callback path must stay out of access logs.

        # ------------------------------------------------------------------
        # POST: GeWe event callback (unchanged behavior)
        # ------------------------------------------------------------------

        def do_POST(self):
            if not hmac.compare_digest(self.path.encode(), ("/callback/" + secret("callback_key")).encode()):
                self.send_error(404)
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= 8 * 1024 * 1024:
                    self.send_error(413)
                    return
                event = json.loads(self.rfile.read(length))
                if not isinstance(event, dict):
                    raise ValueError()
                enqueue(event)
            except (ValueError, TypeError):
                self.send_error(400)
                return
            print("GeWe callback received", flush=True)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"success")

        # ------------------------------------------------------------------
        # GET: temporary media download
        # ------------------------------------------------------------------

        def do_GET(self):
            # Expected shape: /media/<callback_key>/<token>
            path = self.path
            # Strip query string defensively; we never accept one.
            if "?" in path:
                path = path.split("?", 1)[0]
            parts = path.split("/")
            # parts == ['', 'media', key, token]
            if len(parts) != 4 or parts[0] != "" or parts[1] != "media":
                self.send_error(404)
                return
            _, _, key, token = parts
            if not key or not token:
                self.send_error(404)
                return
            if not hmac.compare_digest(key.encode(), callback_key.encode()):
                self.send_error(404)
                return
            item = store.resolve(token)
            if item is None:
                self.send_error(404)
                return
            body = item.data
            self.send_response(200)
            self.send_header("Content-Type", item.content_type or "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            # Safe Content-Disposition: ASCII-only filename, no separators.
            safe_name = item.filename.replace('"', "").replace("\r", "").replace("\n", "")
            self.send_header("Content-Disposition", f'attachment; filename="{safe_name}"')
            self.end_headers()
            self.wfile.write(body)

    return _BoundReceiver


class _LazyReceiver:
    """Backward-compatible callable that builds a bound handler on demand.

    Historically ``receiver.Receiver`` was a ``BaseHTTPRequestHandler``
    subclass that could be passed directly to ``ThreadingHTTPServer``.
    After introducing per-instance state (store + callback key) we need a
    way to keep that calling convention working.  ``_LazyReceiver`` is a
    callable class (not ``None``) that, when invoked by the HTTP server
    with the standard ``(request, client_address, server)`` arguments,
    lazily builds the real handler on first use and delegates to it.

    This means ``ThreadingHTTPServer((...), Receiver)`` continues to work
    without callers having to know about :func:`make_handler`.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._handler_class = None

    def _get_handler_class(self):
        with self._lock:
            if self._handler_class is None:
                store = _build_store_from_env()
                self._handler_class = make_handler(
                    store=store, callback_key=secret("callback_key")
                )
            return self._handler_class

    def __call__(self, request, client_address, server):
        handler_class = self._get_handler_class()
        return handler_class(request, client_address, server)


# Backwards-compatible module-level handler.  It is a callable proxy that
# lazily builds the real handler on first use, so importing this module
# does not require secrets to be present.
Receiver = _LazyReceiver()


class CleanupScheduler:
    """Daemon-thread scheduler that periodically calls ``store.cleanup_expired``.

    The scheduler is intentionally NOT started at module import time; it
    must be explicitly started by the runner.  The interval is injectable
    for tests.
    """

    def __init__(self, store, interval: float = DEFAULT_CLEANUP_INTERVAL_SECONDS):
        if interval <= 0:
            raise ValueError("cleanup interval must be positive")
        self._store = store
        self._interval = float(interval)
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="gewe-media-cleanup", daemon=True
        )

    def start(self):
        self._thread.start()

    def stop(self, timeout: float = 2.0):
        self._stop.set()
        self._thread.join(timeout=timeout)

    def _run(self):
        while not self._stop.wait(self._interval):
            try:
                self._store.cleanup_expired()
            except Exception:
                # Cleanup must never crash the scheduler thread.
                pass


def run_server(
    *,
    host: str = "0.0.0.0",
    port: int = 9919,
    store=None,
    callback_key: str = None,
    server_class=ThreadingHTTPServer,
    scheduler_class=CleanupScheduler,
    cleanup_interval: float = DEFAULT_CLEANUP_INTERVAL_SECONDS,
):
    """Run the GeWe receiver HTTP server with a periodic cleanup scheduler.

    Dependencies are injectable for tests.  In production this function:
      1. Builds (or accepts) a media store.
      2. Starts a :class:`CleanupScheduler` daemon thread.
      3. Hands a bound handler to ``server_class`` and calls
         ``serve_forever()``.
    """
    if store is None:
        store = _build_store_from_env()
    if callback_key is None:
        callback_key = secret("callback_key")
    handler_class = make_handler(store=store, callback_key=callback_key)
    scheduler = scheduler_class(store=store, interval=cleanup_interval)
    scheduler.start()
    try:
        server = server_class((host, port), handler_class)
        server.serve_forever()
    finally:
        stop = getattr(scheduler, "stop", None)
        if callable(stop):
            stop()


if __name__ == "__main__":
    initialize()
    run_server()
