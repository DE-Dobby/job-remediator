"""Offline Python collection and SQLite aggregation, with synthetic authority."""
import hashlib
import json
import sqlite3
import tempfile
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from remediator import dependency_recovery as dr
from remediator.recovery_flow import Check, Work, recover


def sql_sum(inputs):
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE amounts(value INTEGER)")
        db.executemany("INSERT INTO amounts VALUES (?)",
                       [(int(line),) for data in inputs.values() for line in data.split()])
        return str(db.execute("SELECT coalesce(sum(value),0) FROM amounts").fetchone()[0]).encode()


def verify_sum(inputs, result):
    return int(result) == sum(int(n) for data in inputs.values() for n in data.split())


def example(root, now):
    day = (now - timedelta(days=2)).date().isoformat()
    close = now - timedelta(days=1)
    raw = ("export", day)
    daily = ("daily", day)

    def file(name):
        return dr.File(root / name, "v1", close.timestamp())

    # A pinned, read-only source snapshot. Publication is owned by recover().
    snapshot = b"7\n2\n"
    schedule = [
        Work(raw, file("raw"), close, (), "backfill", lambda _: snapshot,
             lambda _, data: data == snapshot),
        Work(daily, file("daily"), close, (raw,), "derive", sql_sum, verify_sum),
    ]

    def probe(w):
        # This demo has one writer. A real adapter must consult scheduler and inventory.
        if w.file.marker.exists():
            return Check(w.key, w.file.version, "committed",
                         hashlib.sha256(w.file.path.read_bytes()).hexdigest())
        return Check(w.key, w.file.version, "absent", owner="never_started", authorized=True,
                     writer_closed=True, paused=False, stopped=False, remaining=1,
                     due=close, deadline=now + timedelta(minutes=10))

    return dict(schedule=schedule, observations=[], probe=probe, journal=root / "claims.db",
                clock=lambda: now)


def main():
    with tempfile.TemporaryDirectory() as directory:
        args = example(Path(directory).resolve(), datetime.now(timezone.utc))
        for execute in (False, True, True):
            print(json.dumps(recover(**args, execute=execute, limit=2)["work"]))


if __name__ == "__main__":
    main()
