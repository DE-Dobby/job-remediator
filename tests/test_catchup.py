"""Compare incremental SQL repairs to an independent full calendar rebuild."""
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator import catchup as c

DAYS = [(date(2024, 1, 1) + timedelta(days=i)).isoformat() for i in range(42)]


class Catchup(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name).resolve() / "result.db"
        c.initialize(self.path, "sales", "v1", DAYS[0])
        self.store = c.plan(self.path).store_id
        self.data = {}

    def put(self, i, generation=1, rows=None, arrival=None):
        day = DAYS[i]
        if rows is None:
            rows = (("a", i + generation), ("b", -2))
        source = c.Source(day, arrival or day, generation, str(generation), rows)
        c.register(self.path, source, verified_digest=source.digest("sales", "v1"))
        self.data[day] = rows

    def apply(self, **kwargs):
        return c.repair(self.path, c.plan(self.path), approved_store=self.store, **kwargs)

    def full(self):
        expected = {}
        for day, rows in self.data.items():
            expected["detail", day] = rows
            expected["daily", day] = (("total", sum(dict(rows).values())),)
            window = [v for d in self.data
                      if 0 <= (date.fromisoformat(day) - date.fromisoformat(d)).days < 7
                      for _, v in self.data[d]]
            expected["rolling7", day] = (("total", sum(window)),)
        for month in {d[:7] for d in self.data}:
            total = sum(v for d in self.data if d.startswith(month) for _, v in self.data[d])
            expected["monthly", month + "-01"] = (("total", total),)
        with closing(sqlite3.connect(self.path)) as db:
            actual = {(k, p): tuple(db.execute(
                "SELECT item,amount FROM result WHERE kind=? AND partition=? ORDER BY item",
                (k, p))) for k, p in db.execute("SELECT kind,partition FROM publication")}
        self.assertEqual(expected, actual)

    def test_union_reopens_closed_month_and_crosses_boundary(self):
        c.advance(self.path, DAYS[-1])
        for i in range(len(DAYS)):
            self.put(i)
        initial = self.apply()
        self.assertEqual(initial.verified_through, DAYS[-1])
        self.full()
        for i in (0, 28, 30):
            self.put(i, 2, (("new", 99),), DAYS[-1])
        with patch.object(c, "_total", wraps=c._total) as calculate:
            p = c.plan(self.path)
            self.assertEqual(calculate.call_count, 3 + 16 + 1)
        self.assertEqual(p.changed_days, [DAYS[i] for i in (0, 28, 30)])
        self.assertIsNone(p.verified_through)
        self.assertEqual(p.collected_through, DAYS[-1])
        keys = {(ch.expected.kind, ch.expected.partition) for ch in p.changes}
        self.assertEqual(keys, {("monthly", DAYS[0])}
                         | {(k, DAYS[i]) for k in ("detail", "daily") for i in (0, 28, 30)}
                         | {("rolling7", d) for d in DAYS[:7] + DAYS[28:37]})
        self.assertEqual(len(keys), len(p.changes))
        result = self.apply()
        self.assertEqual([o.through for o in result.expected if o.kind == "monthly"],
                         [DAYS[30], DAYS[-1]])
        self.full()
        self.put(0, 2, (("new", 99),), DAYS[-1])
        self.assertEqual(result, c.plan(self.path))

    def test_gaps_and_restarts(self):
        c.advance(self.path, DAYS[10], states={DAYS[1]: "off", DAYS[2]: "pending",
                                              DAYS[3]: "error"})
        self.put(0, rows=())
        for i in range(5, 11):
            self.put(i)
        result = self.apply()
        self.assertEqual([s for _, s in result.days[:5]],
                         ["empty", "off", "pending", "error", "missing"])
        self.assertEqual(result.verified_through, DAYS[1])
        self.assertIn(("monthly", DAYS[0]), result.blocked)
        self.assertIn(("rolling7", DAYS[10]), result.blocked)
        for i in (2, 3, 4):
            self.put(i, arrival=DAYS[10])
        self.assertEqual(self.apply().verified_through, DAYS[10])
        self.full()
        c.advance(self.path, DAYS[10], states={DAYS[0]: "pending"})
        self.assertIsNone(c.plan(self.path).verified_through)
        self.put(0, 2, arrival=DAYS[10])
        self.apply()
        self.full()

    def test_consumer_drift_and_conditional_replace(self):
        self.put(0)
        self.apply()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE result SET amount=90 WHERE kind='monthly'")
        reviewed = c.plan(self.path)
        change, = reviewed.changes
        self.assertEqual(change.reason, "error")
        self.assertEqual(change.expected.kind, "monthly")
        self.assertEqual(c.repair(self.path, reviewed), reviewed)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE publication SET version='other' WHERE kind='monthly'")
        with self.assertRaises(ValueError):
            c.repair(self.path, reviewed, approved_store=self.store)
        self.assertEqual(c.read(self.path, change.expected).input_version, "other")
        self.apply()
        self.full()

    def test_concurrent_new_source_and_authority(self):
        self.put(0)
        old = c.plan(self.path)
        with self.assertRaises(ValueError):
            c.repair(self.path, old, approved_store="different")
        self.put(0, 2)
        with self.assertRaises(ValueError):
            c.repair(self.path, old, approved_store=self.store)
        with self.assertRaises(ValueError):
            self.put(0)
        with self.assertRaises(ValueError):
            c.register(self.path, old.latest[0], verified_digest="wrong")
        self.assertIsNone(c.read(self.path, old.expected[0]))
        self.apply()
        self.full()

    def test_rollback_and_lost_ack(self):
        self.put(0)
        self.apply()
        self.put(0, 2)
        before = c.plan(self.path)
        for phase in ("after_partition", "before_commit", "after_commit"):
            def crash(point):
                if point == phase:
                    raise RuntimeError(point)
            with self.assertRaises(RuntimeError):
                self.apply(observer=crash)
            if phase != "after_commit":
                self.assertEqual(before, c.plan(self.path))
        self.assertFalse(c.plan(self.path).changes)
        self.full()

    def test_process_death(self):
        self.put(0)
        before = c.plan(self.path)
        script = """
import os, sys
from remediator import catchup as c
path, store, phase = sys.argv[1:]
c.repair(path, c.plan(path), approved_store=store,
         observer=lambda point: os._exit(41) if point == phase else None)
"""
        for phase in ("before_commit", "after_commit"):
            child = subprocess.run([sys.executable, "-c", script, str(self.path),
                                    self.store, phase])
            self.assertEqual(child.returncode, 41)
            if phase == "before_commit":
                self.assertEqual(c.plan(self.path), before)
        with patch.object(c, "_total", side_effect=AssertionError):
            self.assertEqual(c.plan(self.path).verified_through, DAYS[0])
        self.full()

    def test_corrupt_input_and_unapproved_schema(self):
        self.put(0)
        with closing(sqlite3.connect(self.path)) as db, db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM source")
            db.execute("INSERT INTO source VALUES(?,?,?,?,?,?)",
                       (DAYS[0], DAYS[0], 2, "v2", "[[],[]]", "wrong"))
        with self.assertRaisesRegex(ValueError, "damaged source"):
            c.plan(self.path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE unrelated(id)")
        with self.assertRaisesRegex(ValueError, "unapproved schema"):
            c.plan(self.path)

    def test_row_arrival_is_not_the_business_day(self):
        c.advance(self.path, DAYS[5])
        source = c.Source(DAYS[0], DAYS[4], 1, "v1", (("a", 2), ("b", 5)),
                          (DAYS[1], DAYS[3]))
        with self.assertRaises(ValueError):
            c.register(self.path, source, verified_digest="bad")
        c.register(self.path, source, verified_digest=source.digest("sales", "v1"))
        result = self.apply()
        self.assertEqual(result.latest, (source,))
        self.assertEqual(result.as_of, DAYS[5])
        self.assertEqual(result.verified_through, DAYS[0])
        self.assertEqual(result.expected[0].partition, DAYS[0])

    def test_external_readback_and_postcommit_race(self):
        self.put(0)
        def race(point):
            if point == "after_commit":
                self.put(0, 2)
        result = self.apply(observer=race)
        self.assertIsNone(result.verified_through)
        remote = {}
        def read(o):
            return remote.get(o.scope)
        self.assertEqual(c.publish(result.expected, verify=read, write=lambda _: None),
                         result.expected)
        self.assertFalse(c.publish(result.expected, verify=read,
                                   write=lambda o: remote.update({o.scope: o})))
        self.assertFalse(c.publish(result.expected, verify=read, write=self.fail))
