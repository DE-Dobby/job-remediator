from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from remediator.bad_records import CSV, Column, Limits, Location, Schema, inspect_csv, separate_csv


class RecordTests(unittest.TestCase):
    schema = Schema((Column("day", "date"), Column("id", "integer"),
                     Column("note", "text"), Column("cost", "decimal",
                                                   check=lambda v: v >= 0)),
                    ("day", "id"), unique=True)
    header = b"day,id,note,cost\r\n"

    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.a = CSV("one", Path(root.name) / "sensitive.csv")
        self.b = CSV("two", Path(root.name) / "other.csv")

    def test_locations_and_multiple_errors(self):
        self.a.path.write_bytes(self.header + b'2024-02-29,1,"a,""b""\r\nc",0\r\n'
                                b'2023-02-29,x,"secret\ntext",-1\n2024-01-01,2,,oops\n'
                                b'2024-01-02,3,x\n')
        report = inspect_csv((self.a,), self.schema)
        self.assertEqual((report.status, report.records, report.rejected), ("invalid", 4, 3))
        self.assertEqual([(i.location.record, i.reason, i.columns) for i in report.issues],
                         [(2, "date", ("day",)), (2, "integer", ("id",)),
                          (2, "rule", ("cost",)), (3, "required", ("note",)),
                          (3, "decimal", ("cost",)), (4, "width", ())])
        self.assertEqual(report.issues[0].location, Location("one", 2, 4, 5))
        self.assertEqual(report.issues[-1].location, Location("one", 4, 7, 7))
        self.assertNotIn("secret", repr(report))
        self.assertNotIn("sensitive", repr(report))

        partial = separate_csv((self.a,), self.schema, allow_partial=True)
        self.assertEqual((partial.report.status, partial.rows), ("hold", ()))

    def test_duplicates_and_partial(self):
        original = self.header + b"2024-01-01,1,x,1\n2024-01-01,2,sensitive,2\n"
        self.a.path.write_bytes(original)
        self.b.path.write_bytes(b"cost,id,note,day\n3,01,q,2024-01-01\n4,1,q,2024-01-02\n")
        files = (self.a, self.b)
        self.assertEqual(inspect_csv(files, replace(self.schema, unique=False)).status, "valid")
        with self.assertRaises(PermissionError):
            separate_csv(files, self.schema)
        result = separate_csv(files, self.schema, allow_partial=True)
        self.assertEqual(result.report.status, "incomplete")
        self.assertEqual([(i.location.alias, i.location.record, i.group)
                          for i in result.report.issues], [("one", 1, 1), ("two", 1, 1)])
        self.assertEqual(len(result.rows) + result.report.rejected, result.report.records)
        self.assertEqual([row[2] for row in result.rows], ["sensitive", "q"])
        self.assertNotIn("sensitive", repr(result))
        self.assertEqual(self.a.path.read_bytes(), original)

    def test_uncertain_boundaries_hold_everything(self):
        self.a.path.write_bytes(self.header + b"2024-01-01,1,x,1\n")
        for content, reason in [(b"\xff", "encoding"), (b"", "header_or_delimiter"),
                                (b"id;day;note;cost\n", "header_or_delimiter"),
                                (b"id,id,note,cost\n", "header_or_delimiter"),
                                (self.header + b'1,2,"x\n', "quoting"),
                                (self.header + b'1,2,x"y,3\n', "quoting")]:
            self.b.path.write_bytes(content)
            result = separate_csv((self.a, self.b), self.schema, allow_partial=True)
            self.assertEqual((result.report.status, result.rows), ("hold", ()))
            issue = result.report.issues[-1]
            self.assertEqual((issue.location, issue.reason), (Location("two"), reason))

    def test_delimiter_and_empty(self):
        self.a.path.write_bytes(b"\xef\xbb\xbfday;id;note;cost\n")
        report = inspect_csv((replace(self.a, delimiter=";"),), self.schema)
        self.assertEqual((report.status, report.records), ("valid", 0))
        self.assertEqual(inspect_csv((), self.schema).status, "hold")
        self.assertEqual(inspect_csv((self.b,), self.schema).status, "hold")

    def test_validator_and_limits(self):
        def broken(value):
            raise RuntimeError("sensitive")
        self.a.path.write_bytes(self.header + b"2024-01-01,1,x,1\n")
        schema = replace(self.schema, columns=self.schema.columns[:-1] +
                         (Column("cost", "decimal", check=broken),))
        report = inspect_csv((self.a,), schema)
        self.assertEqual(report.status, "hold")
        self.assertNotIn("sensitive", repr(report))
        with patch("remediator.bad_records.MAX_BYTES", 2):
            self.assertEqual(inspect_csv((self.a,), self.schema).issues[0].reason, "limit")

    def test_budget_shared_by_all_files(self):
        self.a.path.write_bytes(self.header + b"2024-01-01,1,x,1\n")
        self.b.path.write_bytes(self.header + b"2024-01-01,2,x,2\n")
        files = (self.a, self.b)
        size = sum(f.path.stat().st_size for f in files)
        exact = Limits(files=2, rows=2, cells=8, bytes=size)
        self.assertEqual(inspect_csv(files, self.schema, limits=exact).status, "valid")
        for limits in (replace(exact, files=1), replace(exact, rows=1),
                       replace(exact, cells=7), replace(exact, bytes=size - 1)):
            partial = separate_csv(files, self.schema, allow_partial=True, limits=limits)
            self.assertEqual((partial.report.status, partial.rows), ("hold", ()))
            self.assertEqual(partial.report.issues[-1].reason, "limit")

    def test_invalid_budgets(self):
        for kwargs in (dict(rows=0), dict(files=True), dict(cells=1.5),
                       dict(bytes=33 * 1024 * 1024), dict(rows=250_001),
                       dict(files=2049), dict(cells=1_000_001)):
            with self.assertRaises(ValueError):
                Limits(**kwargs)
