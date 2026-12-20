import sqlite3
import unittest
from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from remediator.bad_records import CSV, Column, Limits, Schema
from remediator.data_audit import Evidence, audit


class AuditTests(unittest.TestCase):
    schema = Schema((Column("store", "text"), Column("day", "date"),
                     Column("amount", "decimal")), ("store", "day"))
    evidence = Evidence("daily", "2025-02-01", "s1", "r1", "v2", "v2", "o1",
                        "copy", True, True, True)

    def compare(self, expected, actual, rule="copy", **changes):
        def rows(items):
            return [dict(store=k, day="2025-02-01", amount=v) for k, v in items]
        return audit(self.schema, lambda: rows(expected), lambda: rows(actual),
                     lambda: replace(self.evidence, rule=rule, **changes), rule=rule)

    def test_key_and_value_swaps(self):
        data = [("a", 1), ("b", 2)]
        result = self.compare(data, [("b", 2), ("c", 1)])
        self.assertEqual((result.missing, result.extra, result.changed), (1, 1, 0))
        self.assertEqual(result.affected, (("daily", "2025-02-01"),))
        self.assertEqual(self.compare(data, [("a", 2), ("b", 1)]).changed, 2)

    def test_multiplicity(self):
        data = [("a", 1), ("a", 1), ("a", 2)]
        self.assertEqual(self.compare(data, data[::-1]).status, "match")
        result = self.compare(data, [("a", 1)] * 4)
        self.assertEqual((result.changed, result.extra, result.duplicate), (1, 1, 2))
        self.assertEqual(self.compare(data, data[:1]).missing, 2)

    def test_sum_precision_and_version(self):
        number = "9" * 50
        data = [("a", number + ".10"), ("a", "0.01")]
        exact = [("a", number + ".11")]
        self.assertEqual(self.compare(data, exact, "sum").status, "match")
        self.assertEqual(self.compare(data, [("a", number + ".10")], "sum").changed, 1)
        result = self.compare(data, exact, "sum", used_version="v1")
        self.assertTrue(result.stale)
        self.assertTrue(result.affected)
        self.assertEqual(self.compare(data, exact * 2, "sum").duplicate, 1)

    def test_small_amount_and_unavailable(self):
        data = [("a", Decimal("0.00000001"))]
        self.assertEqual(self.compare(data, [("a", "0.00000001")]).status, "match")

        def unavailable():
            raise RuntimeError("sensitive")

        result = audit(self.schema, unavailable, lambda: [], lambda: self.evidence, rule="copy")
        self.assertEqual(result.status, "unknown")
        self.assertNotIn("sensitive", repr(result))

    def test_unknown_and_empty(self):
        self.assertEqual(self.compare([], []).status, "match")
        for kwargs in (dict(consistent=False), dict(closed=False), dict(committed=False),
                       dict(rule="unregistered")):
            result = self.compare([], [], **kwargs)
            self.assertEqual(result.status, "unknown")
            self.assertFalse(result.affected)
        for data in ([("a", 0.1)], [("a", "NaN")], [("a", None)]):
            self.assertEqual(self.compare(data, data).status, "unknown")
        with patch("remediator.bad_records.MAX_ROWS", 1):
            self.assertEqual(self.compare([("a", 1)] * 2, []).action, "limit")

    def test_observation_changes(self):
        for key in ("schema_id", "run_id", "input_version", "used_version", "output_version"):
            observations = iter([self.evidence, replace(self.evidence, **{key: "other"})])
            result = audit(self.schema, lambda: [], lambda: [], observations.__next__, rule="copy")
            self.assertEqual(result.action, "refresh_snapshot")
            self.assertFalse(result.affected)

    def test_csv_null_and_change(self):
        with TemporaryDirectory() as directory:
            a = CSV("input", Path(directory) / "a.csv")
            b = CSV("output", Path(directory) / "b.csv")
            schema = Schema((Column("id", "integer"), Column("note", "text", True, True)),
                            ("id",))
            a.path.write_bytes(b"id,note\n1,\\N\n")
            b.path.write_bytes(b"note,id\n,1\n")
            self.assertEqual(audit(schema, a, b, lambda: self.evidence, rule="copy").changed, 1)
            b.path.write_bytes(b"note,id\n\\N,1\n")
            self.assertEqual(audit(schema, a, b, lambda: self.evidence, rule="copy").status,
                             "match")

            def modify():
                a.path.write_bytes(b"id,note\n")
                return []
            result = audit(schema, a, modify, lambda: self.evidence, rule="copy")
            self.assertEqual(result.action, "refresh_snapshot")

    def test_sqlite_rows(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE facts(store, day, amount);
                INSERT INTO facts VALUES ('a','2025-02-01','1.23'), ('a','2025-02-01','0.02');
                CREATE TABLE totals(store, day, amount);
                INSERT INTO totals VALUES ('a','2025-02-01','1.25');
                PRAGMA query_only=ON;
                BEGIN;
            """)
            result = audit(self.schema, lambda: db.execute("SELECT * FROM facts"),
                           lambda: db.execute("SELECT * FROM totals"),
                           lambda: replace(self.evidence, rule="sum"), rule="sum")
            self.assertEqual(result.status, "match")

    def test_each_side_has_its_own_budget(self):
        def rows():
            yield dict(store="a", day="2025-02-01", amount=1)

        result = audit(self.schema, rows, lambda: rows(), lambda: self.evidence,
                       rule="copy", limits=Limits(rows=1, cells=3))
        self.assertEqual(result.status, "match")
        result = audit(self.schema, rows, lambda: list(rows()) * 2, lambda: self.evidence,
                       rule="copy", limits=Limits(rows=1))
        self.assertEqual((result.status, result.action, result.affected), ("unknown", "limit", ()))

    def test_surplus_distinct_and_repeated(self):
        result = self.compare([("a", 1), ("a", 2)], [("a", 3), ("a", 3), ("b", 1)])
        self.assertEqual((result.changed, result.duplicate, result.extra), (2, 1, 1))
