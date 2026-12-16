"""Stand-in for whatever receives db2json's events. Development only.

POST /events      accept an NDJSON batch
GET /events       everything accepted so far
DELETE /events    forget it
POST /fail?n=3    answer 503 to the next 3 batches
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from urllib.parse import parse_qs, urlparse

lock = Lock()
captured = bytearray()
failures = 0


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        with lock:
            self.reply(200, bytes(captured))

    def do_DELETE(self):
        with lock:
            captured.clear()
        self.reply(200)

    def do_POST(self):
        global failures
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        url = urlparse(self.path)
        with lock:
            if url.path == "/fail":
                failures = int(parse_qs(url.query)["n"][0])
            elif failures > 0:
                failures -= 1
                return self.reply(503)
            else:
                captured.extend(body)
                print(body.decode(), end="", flush=True)
        self.reply(200)

    def log_message(self, *_):
        pass


ThreadingHTTPServer(("0.0.0.0", 9090), Handler).serve_forever()
