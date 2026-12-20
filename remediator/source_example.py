"""Run with python -m remediator.source_example in a clean installation."""

import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from . import catchup, daily, multi_sink, source
from .multi_sink_local import CsvSink, SQLiteSink


def example(root: Path):
    # A scheduler provides the expected final cut independently of the delivery.
    scope = source.Scope("sales", "2026-01-02", "close-1", "r1", 1)
    with closing(sqlite3.connect(root / "producer.db")) as db, db:
        db.execute("CREATE TABLE orders(day, id PRIMARY KEY, amount INTEGER)")
        db.executemany(
            "INSERT INTO orders VALUES(?,?,?)",
            [(scope.day, "blue", 17), (scope.day, "red", 4)],
        )
        query = "SELECT id,amount FROM orders WHERE day=? ORDER BY id"
        evidence = source.capture(
            scope, db.execute(query, (scope.day,)), closed=True, complete=True
        )
        shipment = tuple(db.execute(query, (scope.day,)))

    store = root / "daily.db"
    catchup.initialize(store, scope.job, scope.revision, scope.day)
    approved = catchup.plan(store).store_id
    sinks = {"sql": SQLiteSink(root / "consumer.db"), "csv": CsvSink(root / "exports")}
    # Only this process owns the disposable stores.
    permits = {
        "fenced": lambda: True,
        "authorize": lambda name, _: name in sinks,
        "budget": 12,
    }

    def project(rows):
        return {
            "sql": {key: str(amount) for key, amount in rows},
            "csv": {"total": str(sum(amount for _, amount in rows))},
        }

    def tick(received):
        snapshot = multi_sink.reconcile_source(
            root / "copies.db",
            scope,
            received,
            evidence,
            sinks,
            transform=project,
            apply=True,
            **permits,
        )
        day = catchup.Source(
            scope.day, scope.day, scope.generation, scope.input_version, received
        )
        progress = daily.run(
            store,
            root / "publications.db",
            sinks,
            deliveries=[daily.Delivery(day, evidence)],
            approved_store=approved,
            approve_sql=lambda plan: plan.store_id == approved,
            **permits,
        )
        check = snapshot.source_check
        print(
            check.scope.day,
            check.reason,
            check.missing,
            snapshot.complete,
            progress.complete,
        )
        return snapshot.complete and progress.complete

    if (
        tick(shipment[:-1])
        or sinks["sql"].path.exists()
        or sinks["csv"].directory.exists()
    ):
        raise RuntimeError("incomplete delivery published")
    if not tick(shipment) or not tick(shipment):
        raise RuntimeError("recovery failed")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        example(Path(directory).resolve())
