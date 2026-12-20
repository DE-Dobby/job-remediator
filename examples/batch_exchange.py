"""Two local processes, separate state, synthetic orders. Run python -m examples.batch_exchange."""

import multiprocessing
import sqlite3
import time
from contextlib import closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from socketserver import TCPServer
from tempfile import TemporaryDirectory

from remediator.batch import Batch, BatchBlocked

DAY = "2026-01-02"


def receive(port, delivery):
    # The child gets the ordinary delivery and a port, never a producer path.
    def exchange(request):
        with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
            conn.request("POST", "/orders", body=request)
            response = conn.getresponse()
            if response.status != 200:
                raise BatchBlocked("producer refused request")
            return response.read()

    with TemporaryDirectory() as state, closing(sqlite3.connect(":memory:")) as db:
        batch = Batch(state, "orders", DAY, key="id", exchange=exchange)
        db.execute("CREATE TABLE orders(id TEXT PRIMARY KEY, amount INTEGER)")
        with db:
            db.execute("BEGIN IMMEDIATE")
            rows = batch.repair(
                delivery,
                allowed=lambda: DAY in approved_days,
                fenced=lambda: db.in_transaction,
            )
            db.executemany("INSERT INTO orders VALUES(:id, :amount)", rows)
        result = db.execute("SELECT * FROM orders ORDER BY id").fetchall()
        assert result == [("a", 10), ("b", 20)]
        assert not (Path(state) / "source.db").exists()
        print("Consumer committed", result)


# Fixed permission for disposable data only. Use live, authenticated application
# permissions for any real archive. This sample serves only on loopback.
approved_days = {DAY}


def main():
    with TemporaryDirectory() as state:
        sender = Batch(state, "orders", DAY, key="id")
        original = [{"id": "a", "amount": 10}, {"id": "b", "amount": 20}]
        sender.seal(original, retain=True)

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.connection.settimeout(5)
                length = int(self.headers.get("Content-Length", 0))
                if self.path != "/orders" or not 0 < length <= 65536:
                    self.send_error(400)
                    return
                try:
                    reply = sender.respond(
                        self.rfile.read(length), allowed=lambda: DAY in approved_days
                    )
                except BatchBlocked:
                    self.send_error(403)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

        # Serve HTTP on loopback without a reverse DNS lookup at startup.
        with TCPServer(("127.0.0.1", 0), Handler) as server:
            server.timeout = 0.1
            process = multiprocessing.get_context("spawn").Process(
                target=receive, args=(server.server_address[1], original[1:])
            )
            process.start()
            try:
                deadline = time.monotonic() + 20
                while process.is_alive() and time.monotonic() < deadline:
                    server.handle_request()
            finally:
                if process.is_alive():
                    process.terminate()
                process.join()
            if process.exitcode != 0:
                raise RuntimeError("consumer did not finish")
        assert not (Path(state) / "staging.db").exists()


if __name__ == "__main__":
    main()
