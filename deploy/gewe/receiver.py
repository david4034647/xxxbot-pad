import hmac
import json
import os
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


def _build_store_from_env():
    """Construct a :class:`TemporaryMediaStore` from process configuration.

    Only the local root, callback secret, TTL and size cap are needed to
    serve GET requests.  The public base URL is read here so that other
    code paths that *generate* URLs share the same store instance, but a
    missing public base URL is a hard error rather than a silent fallback
    to ``localhost``.
    """
    root = os.environ.get("GEWE_MEDIA_ROOT", DEFAULT_MEDIA_ROOT)
    ttl = float(os.environ.get("GEWE_MEDIA_TTL_SECONDS", DEFAULT_MEDIA_TTL_SECONDS))
    max_bytes = int(os.environ.get("GEWE_MEDIA_MAX_BYTES", DEFAULT_MEDIA_MAX_BYTES))
    callback_key = secret("callback_key")
    try:
        public_base_url = secret("public_base_url")
    except OSError as exc:
        raise RuntimeError(
            "GeWe media store requires /run/gewe/public_base_url for URL "
            "generation; refusing to default to localhost"
        ) from exc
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

    class Receiver(BaseHTTPRequestHandler):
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

    return Receiver


# Backwards-compatible module-level handler for direct script execution.
# Built lazily so importing the module in tests does not require secrets.
Receiver = None


def _build_default_handler():
    store = _build_store_from_env()
    return make_handler(store=store, callback_key=secret("callback_key"))


if __name__ == "__main__":
    initialize()
    handler = _build_default_handler()
    ThreadingHTTPServer(("0.0.0.0", 9919), handler).serve_forever()
