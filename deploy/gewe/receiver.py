import hmac
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from inbox import enqueue, initialize, secret


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # The private callback path must stay out of access logs.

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


if __name__ == "__main__":
    initialize()
    ThreadingHTTPServer(("0.0.0.0", 9919), Receiver).serve_forever()
