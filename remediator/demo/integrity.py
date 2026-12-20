"""Synthetic closed daily export. Run with python -m remediator.demo.integrity."""
import hashlib
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator.bad_records import CSV, Column, Schema
from remediator.data_audit import Evidence
from remediator.dependency_recovery import File
from remediator.incremental import Plan, Source
from remediator.integrity import RAW, Backfill, Batch, csv_page, review
from remediator.recovery_flow import Check, Work


def digest(data):
    return hashlib.sha256(data).hexdigest()


def example(root, db):
    now = datetime.now(timezone.utc)
    close = now - timedelta(days=1)
    day = (close - timedelta(days=1)).date().isoformat()
    pages = (b'id,qty\n"a,b",2\n', b'id,qty\nc,4\n')
    db.row_factory = sqlite3.Row
    db.execute("create table orders(id text primary key, qty integer)")
    db.executemany("insert into orders values (?,?)", [("a,b", 2), ("c", 4)])
    db.commit()
    db.execute("begin")
    old = root / "first.csv"
    old.write_bytes(b'id,qty\n"a,b",4\nc,2\n')
    target = File(root / "second.csv", "second", close.timestamp())
    key = ("exports", day)
    plan = Plan("pages", *key, "run1", "input2", "extract1", "format1",
                RAW, ("ordinal",), 4, int(now.timestamp()) + 300)
    schema = Schema((Column("id", "text"), Column("qty", "integer")), ("id",), True)
    evidence = Evidence(*key, "format1", "run1", "input2", "input1", "first",
                        "copy", True, True, True)
    batch = Batch(plan, schema, lambda: db.execute("select id,qty from orders"),
                  CSV("first", old), lambda: evidence,
                  manifest=tuple((f"part{i}", digest(b)) for i, b in enumerate(pages, 1)))

    def fetch(plan, cursor):
        i = int(cursor or 0)
        return csv_page(plan.snapshot, i+1, pages[i], str(i+1) if i+1 < len(pages) else None)

    registry = {"pages": Source(lambda p: "input2", fetch, lambda p: True)}

    def probe(w):
        if target.marker.exists():
            return Check(key, target.version, "committed", digest(target.path.read_bytes()))
        return Check(key, target.version, "absent", owner="never_started",
                     authorized=True, writer_closed=True, paused=False, stopped=False,
                     remaining=1, due=close, deadline=now + timedelta(minutes=5))

    def rebuild(inputs):
        # Each reviewed fragment has the same header and a final newline.
        return pages[0] + b"".join(page.partition(b"\n")[2] for page in pages[1:])

    work = Work(key, target, close, route="backfill", transform=rebuild,
                verify=lambda inputs, data: data.startswith(b"id,qty\n"))
    spec = dict(timezone="UTC", day_start="00:00", available_from=day, as_of=day,
                jobs={key[0]: dict(grain="day", depends_on={})})
    registration = Backfill(plan, work, spec, root / "claims.db", probe, list, evidence,
                            digest(old.read_bytes()), CSV("second", target.path),
                            lambda: replace(evidence, used_version=plan.snapshot,
                                            output_version=target.version,
                                            committed=target.marker.exists()))
    return batch, registry, registration


def main():
    with TemporaryDirectory() as folder, closing(sqlite3.connect(":memory:")) as db:
        root = Path(folder).resolve()
        batch, registry, registration = example(root, db)
        path = root / "pages.db"
        first = review(path, batch, registry, create=True, write=True)
        print(first.status, first.publication.changed, first.publication.stale)
        final = review(path, batch, backfill=registration, execute=True)
        print(final.correction, final.status)
        assert final.status == "verified"


if __name__ == "__main__":
    main()
