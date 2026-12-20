"""Synthetic daily account totals. Run with python -m remediator.recovery_fixture."""

import csv
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from functools import partial

from remediator.recovery_testing import Adapter, Scope, Snapshot, check_recovery


def initialize(root, scope):
    with closing(sqlite3.connect(root / "daily.db")) as db:
        db.execute("CREATE TABLE totals(account TEXT, amount INTEGER, version TEXT)")
        db.execute("CREATE TABLE publications(scope TEXT PRIMARY KEY)")


def run(root, scope, rows, observer, *, store, defect):
    totals = {}
    for account, value in rows:
        totals[account] = totals.get(account, 0) + value
        observer("collecting")
    if len(rows) != 3:  # Independent source manifest for this fixture.
        return
    output = [(key, total, scope.input_version) for key, total in totals.items()]
    if defect == "drop":
        output.pop()
    if defect == "swap":
        output = [
            (key, amount, version)
            for (key, _, version), (_, amount, _) in zip(output, reversed(output))
        ]
    if store == "csv":
        with tempfile.NamedTemporaryFile(
            dir=root, mode="w", newline="", delete=False
        ) as f:
            csv.writer(f).writerows(output)
        target = root / "daily.csv"
        observer("before_commit")
        if defect == "append":
            with target.open("a", newline="") as f:
                csv.writer(f).writerows(output)
        elif defect == "rewrite":
            os.replace(f.name, target)
        else:
            try:
                os.link(f.name, target)
            except FileExistsError:
                return
        # Count only successful publications, before the injected crash.
        with tempfile.NamedTemporaryFile(dir=root, prefix="published-", delete=False):
            pass
        observer("after_commit")
        return

    with closing(sqlite3.connect(root / "daily.db")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        identity = json.dumps(vars(scope), sort_keys=True)
        if db.execute(
            "SELECT 1 FROM publications WHERE scope=?", (identity,)
        ).fetchone():
            return
        db.executemany("INSERT INTO totals VALUES (?, ?, ?)", output)
        if defect == "split":
            db.commit()
            observer("after_commit")
        db.execute("INSERT INTO publications VALUES (?)", (identity,))
        observer("before_commit")
        db.commit()
        observer("after_commit")


def read(root, scope, *, store):
    if store == "csv":
        target = root / "daily.csv"
        if not target.exists():
            return Snapshot((), 0)
        with target.open(newline="") as f:
            rows = list(csv.reader(f))
        writes = sum(1 for _ in root.glob("published-*"))
    else:
        with closing(sqlite3.connect(root / "daily.db")) as db:
            rows = db.execute("SELECT account, amount, version FROM totals").fetchall()
            writes = db.execute("SELECT count(*) FROM publications").fetchone()[0]
    return Snapshot(
        tuple((key, f"{value}@{version}") for key, value, version in rows), writes
    )


def example(store="sqlite", defect=None):
    return Adapter(
        Scope("daily", "2025-01-01", "v1", "rules1"),
        (("a", 2), ("b", 4), ("a", 5)),
        initialize,
        partial(run, store=store, defect=defect),
        partial(read, store=store),
        Snapshot((("a", "7@v1"), ("b", "4@v1")), 1),
    )


def main():
    for backend in ("sqlite", "csv"):
        result = check_recovery(example(backend))
        result.assert_passed()
        print(backend, len(result.cases), "scenarios passed")


if __name__ == "__main__":
    main()
