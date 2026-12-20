"""Disposable, synthetic scheduled recovery with independent pre-load intake."""

import json
import sqlite3
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from . import catchup, source
from .multi_sink_local import CsvSink, SQLiteSink
from .recollection import recover
from .recollection_local import Local


def snapshot(path, scope, rows):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            "CREATE TABLE cut(job,day,version,revision,generation,closed,complete)"
        )
        db.execute(
            "INSERT INTO cut VALUES(?,?,?,?,?,1,1)", tuple(asdict(scope).values())
        )
        db.execute("CREATE TABLE items(id,amount,fingerprint)")
        db.execute("CREATE INDEX lookup ON items(fingerprint)")
        db.executemany(
            "INSERT INTO items VALUES(?,?,?)",
            [(k, v, source.fingerprint(k)) for k, v in rows],
        )


def fixture(root):
    scope = source.Scope("orders", "2026-01-02", "final-1", "code1", 1)
    provider = Local(
        *(
            root / name
            for name in (
                "head.json",
                "intake.db",
                "producer.db",
                "delivery.json",
                "archive.db",
            )
        )
    )
    rows = (("a", 5), ("b", 8), ("c", 3))
    snapshot(provider.intake, scope, rows)
    snapshot(provider.archive, scope, rows)
    snapshot(provider.producer, scope, rows[:-1])
    provider.delivery.write_text(
        json.dumps({"scope": asdict(scope), "observed": True, "rows": rows[:1]}),
        encoding="utf8",
    )
    provider.head.write_text(json.dumps(asdict(scope)), encoding="utf8")
    return provider


def project(rows):
    return {
        "sql": {k: str(v) for k, v in rows},
        "csv": {"total": str(sum(v for _, v in rows))},
        "index": {k: "order " + k for k, _ in rows},
    }


def example(root):
    provider = fixture(root)
    scope = provider.latest()
    sinks = {
        "sql": SQLiteSink(root / "consumer.db"),
        "csv": CsvSink(root / "csv"),
        "index": SQLiteSink(root / "search.db", search=True),
    }
    # This process owns the temporary directory and all its destinations.
    options = {
        "latest": provider.latest,
        "load": provider.load,
        "supply": provider.supply,
        "apply": True,
        "policy": lambda cut: cut == scope,
        "fenced": lambda: True,
        "authorize": lambda name, snapshot: name in sinks,
    }
    report = recover(root / "ledger.db", sinks, transform=project, **options)
    store = root / "daily.db"
    catchup.initialize(store, scope.job, scope.revision, scope.day)
    approved = catchup.plan(store).store_id
    day = recover(
        root / "days.db",
        sinks,
        store=store,
        approved_store=approved,
        approve_sql=lambda plan: plan.store_id == approved,
        **options,
    )
    # A separate consumer with only producer evidence can recover transport loss.
    legacy = recover(
        root / "producer-only.db",
        {"sql": SQLiteSink(root / "legacy.db")},
        mode="producer",
        **(options | {"load": provider.load_producer}),
    )
    if not legacy.complete or legacy.audits[0].origin.reason != "intake_unchecked":
        raise RuntimeError(legacy.reason)
    print("producer only", legacy.audits[0].origin.reason)
    for result in (report, day):
        if not result.complete:
            raise RuntimeError(result.reason, result.events)
        audit = result.audits[0]
        print(
            "missing before storage",
            audit.origin.missing,
            "in transit",
            audit.transit.missing,
            "consumer",
            result.reason,
        )


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        example(Path(directory).resolve())
