"""Run with python3 -m examples.incremental_local from the repository root."""

import csv
import hashlib
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

from remediator.incremental import Page, Plan, Source, collect


def demo(root):
    names = ("bucket", "id", "text")
    data = tuple(dict(zip(names, (i // 4, i, f'line, "{i}"\n한글'))) for i in range(12))
    paths = tuple(root / f"{i}.csv" for i in range(4))
    for i, path in enumerate(paths):
        with path.open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=names)
            writer.writeheader()
            writer.writerows(data[i * 3:i * 3 + 3])
    table = root / "source.db"
    with closing(sqlite3.connect(table)) as db:
        db.execute("CREATE TABLE src(bucket INTEGER, id INTEGER, text TEXT, PRIMARY KEY(bucket,id))")
        db.executemany("INSERT INTO src VALUES (:bucket,:id,:text)", data)
        db.commit()

    def memory(cursor):
        start = int(cursor or 0)
        return data[start:start + 3], str(start + 3) if start + 3 < len(data) else None

    def files(cursor):
        index = int(cursor or 0)
        with paths[index].open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != list(names):
                raise ValueError
            rows = tuple(dict(bucket=int(r["bucket"]), id=int(r["id"]), text=r["text"])
                         for r in reader)
        return rows, str(index + 1) if index + 1 < len(paths) else None

    def sql(cursor):
        key = tuple(map(int, cursor.split(","))) if cursor else (-1, -1)
        with closing(sqlite3.connect(table.as_uri() + "?mode=ro", uri=True)) as db:
            rows = db.execute("SELECT bucket,id,text FROM src WHERE (bucket,id) > (?,?) "
                              "ORDER BY bucket,id LIMIT 4", key).fetchall()
        token = f"{rows[2][0]},{rows[2][1]}" if len(rows) > 3 else None
        return tuple(dict(zip(names, row)) for row in rows[:3]), token

    def fingerprint(items):
        return hashlib.sha256(b"".join(hashlib.sha256(p.read_bytes()).digest()
                                       for p in items)).hexdigest()

    for name, read, version in (
        ("pages", memory, lambda: "fixed-memory"),
        ("csv", files, lambda: fingerprint(paths)),
        ("sql", sql, lambda: fingerprint([table])),
    ):
        calls = []

        def fetch(plan, cursor):
            calls.append(cursor)
            if len(calls) == 3:
                raise InterruptedError
            return Page(plan.snapshot, *read(cursor))

        plan = Plan(name, "example", "window-1", "run-1", version(), "q1", "s1",
                    (("bucket", "int"), ("id", "int"), ("text", "str")),
                    ("bucket", "id"), 8, int(time.time()) + 120)
        registry = {name: Source(lambda p: version(), fetch, lambda p: True)}
        dest = root / name
        first = collect(dest, plan, registry, create=True, write=True)
        assert (first.reason, first.pages, first.attempts) == ("adapter", 2, 3)
        resumed = collect(dest, plan, registry, write=True)
        assert resumed.status == "complete" and resumed.rows == data
        assert collect(dest, plan, registry, write=True) == resumed
        assert len(calls) == 5
        full = collect(root / (name + "-full"), plan, registry, create=True, write=True)
        assert full.rows == resumed.rows and full.attempts == 4
        assert calls[:2] + calls[3:5] == calls[5:] and calls[2] == calls[3]
        print(name, "12 ordered rows verified, full 4 requests, interrupted 3 + resumed 2")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        demo(Path(directory))
