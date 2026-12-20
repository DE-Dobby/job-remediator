import multiprocessing
import os
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from examples.incremental_local import demo
from remediator.incremental import ExpiredCursor, Page, Plan, Source, collect


def fetch(plan, cursor):
    index = int(cursor or 1)
    return Page(plan.snapshot, ({"id": index},), str(index + 1) if index < 100 else None)


def run(path, plan, reader=fetch, create=False, allowed=lambda p: True):
    registry = {"local": Source(lambda p: "v", reader, allowed)}
    return collect(path, plan, registry, write=True, create=create)


def crash(path, plan, target, after):
    connect = sqlite3.connect

    class ExitAtCommit(sqlite3.Connection):
        def commit(self):
            pages, attempts = self.execute("SELECT pages, attempts FROM progress").fetchone()
            if pages == attempts == target:
                if after:
                    super().commit()
                os._exit(17)
            super().commit()

    with patch("sqlite3.connect", lambda *a, **kw: connect(*a, factory=ExitAtCommit, **kw)):
        run(path, plan, create=True)


def occupy(path, plan, started, release):
    def wait(p, c):
        started.set()
        if not release.wait(10):
            raise TimeoutError
        return Page("v", (), None)

    assert run(path, plan, wait, True).status == "complete"


class CollectionTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "run"
        self.plan = Plan("local", "job", "window", "run", "v", "query", "schema",
                         (("id", "int"),), ("id",), 101, int(time.time()) + 120)

    def test_examples(self):
        demo(self.path.parent)

    def test_process_exit(self):
        for target, after in ((73, False), (73, True), (100, True)):
            with self.subTest(target=target, after=after):
                path = self.path.with_name(f"case-{target}-{after}")
                proc = multiprocessing.get_context("spawn").Process(
                    target=crash, args=(path, self.plan, target, after))
                proc.start()
                proc.join(20)
                self.assertEqual(proc.exitcode, 17)
                prefix = collect(path, self.plan)
                pages = target if after else target - 1
                self.assertEqual((prefix.pages, prefix.attempts), (pages, target))
                calls = []

                def track(p, c):
                    calls.append(int(c))
                    return fetch(p, c)

                result = run(path, self.plan, track)
                self.assertEqual(result.rows, tuple({"id": i} for i in range(1, 101)))
                self.assertEqual(run(path, self.plan, track), result)
                self.assertEqual(calls, list(range(pages + 1, 101)))

    def test_contention(self):
        ctx = multiprocessing.get_context("spawn")
        started, release = ctx.Event(), ctx.Event()
        proc = ctx.Process(target=occupy, args=(self.path, self.plan, started, release))
        proc.start()
        try:
            self.assertTrue(started.wait(10))
            self.assertEqual(run(self.path, self.plan).reason, "busy")
        finally:
            release.set()
            proc.join(15)
        self.assertEqual(proc.exitcode, 0)
        self.assertEqual(collect(self.path, self.plan).attempts, 1)

    def test_damage(self):
        for reason, statement in (
            ("checkpoint_ahead", "UPDATE progress SET pages=2"),
            ("checkpoint_behind", "UPDATE progress SET pages=0"),
            ("checkpoint_mismatch", "UPDATE progress SET cursor='x'"),
            ("receipt_or_value_damage", """UPDATE landing SET payload='{"id":3}'"""),
            ("partial_landing", "DELETE FROM landing"),
            ("unreceipted_rows", "INSERT INTO landing VALUES (2,0,'{}')"),
            ("storage_schema", "ALTER TABLE landing ADD COLUMN more TEXT"),
        ):
            path = self.path.with_name(reason)
            run(path, self.plan, lambda p, c: Page("v", ({"id": 1},), None), True)
            with closing(sqlite3.connect(path)) as db:
                db.execute(statement)
                db.commit()
            self.assertEqual(run(path, self.plan).reason, reason)

    def test_bad_pages(self):
        for reason, page in (
            ("key_tie", Page("v", ({"id": 1}, {"id": 1}), None)),
            ("late_key", Page("v", ({"id": 2}, {"id": 1}), None)),
            ("row_schema", Page("v", ({"id": True},), None)),
            ("repeated_cursor", Page("v", (), "secret")),
            ("snapshot_changed", Page("new", (), None)),
        ):
            path = self.path.with_name(reason)
            result = run(path, self.plan, lambda p, c: page, True)
            self.assertEqual(result.reason, reason)
            self.assertNotIn("secret", repr(result))
            self.assertEqual(collect(path, self.plan).count, 0)

    def test_budget_and_identity(self):
        plan = replace(self.plan, max_attempts=2)

        def expire(p, c):
            if c:
                raise ExpiredCursor("secret")
            return Page("v", (), "secret")

        self.assertFalse(self.path.exists())
        self.assertEqual(collect(self.path, plan).status, "held")
        self.assertFalse(self.path.exists())
        self.assertEqual(run(self.path, plan, expire, True).reason, "expired_cursor")
        self.assertEqual(run(self.path, plan).reason, "budget")
        for field, reason in (("snapshot", "snapshot_changed"), ("window", "wrong_run_or_query"),
                              ("schema_version", "schema_changed"), ("deadline", "limits_changed")):
            value = 1 if field == "deadline" else "changed"
            self.assertEqual(run(self.path, replace(plan, **{field: value})).reason, reason)

    def test_gates(self):
        self.assertEqual(run(self.path, replace(self.plan, deadline=1), create=True).reason,
                         "deadline")
        self.assertEqual(collect(self.path, self.plan, write=True).reason, "unregistered")
        allowed = [True]

        def stop(p, c):
            allowed[0] = False
            return fetch(p, c)

        result = run(self.path, self.plan, stop, True, lambda p: allowed[0])
        self.assertEqual(result.reason, "stopped")
        self.assertEqual(collect(self.path, self.plan).count, 0)
        self.assertEqual(collect(self.path, self.plan).attempts, 1)

    def test_unknown_commit(self):
        connect = sqlite3.connect

        class LostReply(sqlite3.Connection):
            def commit(self):
                super().commit()
                if self.execute("SELECT pages FROM progress").fetchone() == (1,):
                    raise OSError("secret")

        with patch("sqlite3.connect", lambda *a, **kw: connect(*a, factory=LostReply, **kw)):
            result = run(self.path, self.plan, lambda p, c: Page("v", (), None), True)
        self.assertEqual(result.reason, "commit_unknown")
        self.assertEqual(collect(self.path, self.plan).status, "complete")
        self.assertEqual(run(self.path, self.plan).attempts, 1)

    def test_changed_during_fetch(self):
        version = ["v"]

        def change(p, c):
            version[0] = "next"
            return fetch(p, c)

        registry = {"local": Source(lambda p: version[0], change, lambda p: True)}
        result = collect(self.path, self.plan, registry, create=True, write=True)
        self.assertEqual(result.reason, "snapshot_changed")
        inspected = collect(self.path, self.plan)
        self.assertEqual((inspected.pages, inspected.count, inspected.attempts), (0, 0, 1))
