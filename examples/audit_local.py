"""Synthetic immutable CSV copy and transactional SQLite rollup."""
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from remediator.bad_records import CSV, Column, Schema, inspect_csv, separate_csv
from remediator.data_audit import Evidence, audit

schema = Schema((Column("shop", "text"), Column("amount", "decimal")), ("shop",))


def copy_example(root):
    source = CSV("closed", root / "closed.csv")
    output = CSV("published", root / "published.csv")
    source.path.write_bytes(b"shop,amount\nA,10\nB,20\n")
    output.path.write_bytes(b"amount,shop\n20,A\n10,B\n")
    # The example owns both immutable files and their generation inventory.
    snapshot = Evidence("sales", "2025-03-01", "s1", "run1", "i1", "i1", "o1",
                        "copy", closed=True, committed=True, consistent=True)
    result = audit(schema, source, output, lambda: snapshot, rule="copy")
    assert result.changed == 2
    print(result)
    candidate = CSV("candidate", root / "candidate.csv")
    candidate.path.write_bytes(b'shop,amount\n"A\nB",bad\nC,20\n')
    report = inspect_csv((candidate,), schema)
    print(report)
    partial = separate_csv((candidate,), schema, allow_partial=True)
    assert partial.report.status == "incomplete" and len(partial.rows) == 1


def sum_example(db):
    db.executescript("""
        CREATE TABLE facts(shop TEXT, amount TEXT);
        CREATE TABLE totals(shop TEXT, amount TEXT);
        CREATE TABLE inventory(current_id TEXT, used_id TEXT, output_id TEXT);
        INSERT INTO facts VALUES ('A','0.10'), ('A','0.21');
        INSERT INTO totals VALUES ('A','0.30');
        INSERT INTO inventory VALUES ('i2','i1','o1');
        PRAGMA query_only=ON;
        BEGIN;
    """)
    db.row_factory = sqlite3.Row

    def observe():
        current, used, output = db.execute("SELECT * FROM inventory").fetchone()
        return Evidence("sales", "2025-03-01T09:00+09:00", "s1", "run2",
                        current, used, output, "sum",
                        closed=True, committed=True, consistent=db.in_transaction)

    result = audit(schema, lambda: db.execute("SELECT shop, amount FROM facts"),
                   lambda: db.execute("SELECT amount, shop FROM totals"), observe, rule="sum")
    assert result.stale and result.changed == 1
    print(result)
    db.rollback()


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        copy_example(Path(directory))
    with closing(sqlite3.connect(":memory:")) as connection:
        sum_example(connection)
