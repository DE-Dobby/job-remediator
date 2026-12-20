"""Try python -m examples.batch from the checkout with job-remediator installed."""

import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator.batch import Batch, BatchBlocked


def load(batch, delivery, db):
    # This example has one writer, holding SQLite's write lock until commit.
    with db:
        db.execute("BEGIN IMMEDIATE")

        def may_repair():
            return db.execute("SELECT enabled FROM approval").fetchone() == (1,)

        rows = batch.repair(
            delivery, allowed=may_repair, fenced=lambda: db.in_transaction
        )
        db.execute("DELETE FROM orders")
        db.executemany("INSERT INTO orders VALUES(:id, :amount)", rows)


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        batch = Batch(root / "batch", "orders", "2026-01-02", key="id")
        orders = [{"id": "a", "amount": 10}, {"id": "b", "amount": 20}]
        batch.seal(orders, retain=True)

        delivery = orders[1:]
        try:
            batch.check(delivery)
        except BatchBlocked as exc:
            print("Check stopped the partial delivery:", exc)
        else:
            raise AssertionError("expected a missing order")

        with closing(sqlite3.connect(root / "business.db")) as db:
            db.execute("CREATE TABLE orders(id TEXT PRIMARY KEY, amount INTEGER)")
            db.execute("CREATE TABLE approval(enabled INTEGER)")
            with db:
                db.execute("INSERT INTO approval VALUES(0)")
            try:
                load(batch, delivery, db)
            except BatchBlocked as exc:
                print("Recovery blocked:", exc)
            else:
                raise AssertionError("expected a denied recovery")
            assert db.execute("SELECT * FROM orders").fetchall() == []

            with db:
                db.execute("UPDATE approval SET enabled=1")
            for _ in range(2):
                load(batch, delivery, db)
                result = db.execute("SELECT * FROM orders ORDER BY id").fetchall()
                assert result == [("a", 10), ("b", 20)]
            print("Orders after recovery and a replay:", result)


if __name__ == "__main__":
    main()
