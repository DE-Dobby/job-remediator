"""Local Airflow HTTP fixture for retry and review tests."""
import json
import threading
import urllib.parse

DAG, TASK, RUN = "dag_a", "run", "manual__1"


class FakeAirflow:
    """Task instance state and the clears it was asked for.

    state/try_number: what GET returns. A clear sets the state to 'scheduled' unless
    `stay_failed` (a stale read), or 'failed' again on the next try with `refail`. `down`
    makes the next `down` clears answer HTTP 503 before doing anything.
    """

    def __init__(self):
        import http.server
        self.state, self.try_number, self.clears = "failed", 1, 0
        self.stay_failed = self.refail = False
        self.down = 0
        self.lock = threading.Lock()
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _send(self, code, body):
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):                                         # noqa: N802
                path = urllib.parse.urlparse(self.path).path
                if path.endswith(f"/dagRuns/{RUN}/taskInstances/{TASK}"):
                    with outer.lock:
                        return self._send(200, {"dag_id": DAG, "dag_run_id": RUN,
                                                "task_id": TASK, "map_index": -1,
                                                "state": outer.state,
                                                "try_number": outer.try_number})
                self._send(404, {})

            def do_POST(self):                                        # noqa: N802
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if self.path == "/auth/token":
                    return self._send(200, {"access_token": "t"})
                if self.path.endswith("/clearTaskInstances"):
                    with outer.lock:
                        if outer.down:
                            outer.down -= 1
                            return self._send(503, {})
                        if outer.state != "failed":
                            return self._send(200, {"task_instances": []})
                        outer.clears += 1
                        if outer.refail:
                            outer.try_number += 1
                        elif not outer.stay_failed:
                            outer.state = "scheduled"
                    return self._send(200, {"task_instances": [json.loads(body) and {}]})
                self._send(404, {})

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=lambda: self.server.serve_forever(0.01), daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
