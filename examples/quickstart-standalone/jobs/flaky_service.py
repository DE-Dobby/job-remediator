"""A small HTTP service that fails the way services do, for the quickstart's HTTP tasks.

GET /orders/<n>     the first two calls of a name answer 429 (then 200): rate limiting
GET /report/<n>     the first call of a name answers 503 (then 200)
GET /missing        404, always
Counts live in memory: restart the service and it forgets."""
import collections
import http.server
import json

calls = collections.Counter()


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):                                  # noqa: N802
        kind, _, name = self.path.strip("/").partition("/")
        calls[self.path] += 1
        n = calls[self.path]
        status = 404 if kind == "missing" else 429 if kind == "orders" and n <= 2 \
            else 503 if kind == "report" and n <= 1 else 200
        body = json.dumps({"path": self.path, "call": n}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


http.server.ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
