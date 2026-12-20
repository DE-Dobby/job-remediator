import os
import sqlite3
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator.multi_sink import Batch, Conflict, Target, digest, reconcile
from remediator.multi_sink_local import CsvSink, PostgresSink, SQLiteSink


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ledger = self.root / "ledger"
        self.sql = SQLiteSink(self.root / "sql")
        self.csv = CsvSink(self.root / "csv")
        self.rows = {"a": "one", "b": "two,\n한글"}
        self.batch = Batch("daily", "2024-02-29", "v1", "rule", 1, digest(self.rows))
        self.targets = {
            "sql": Target(self.sql, self.rows),
            "csv": Target(self.csv, {"total": "2"}),
        }

    def resume(self, **kwargs):
        options = {
            "apply": True,
            "budget": 2,
            "authorize": lambda n, s: True,
            "fenced": lambda: True,
        }
        return reconcile(self.ledger, self.batch, self.targets, **(options | kwargs))

    def query(self, sql):
        db = sqlite3.connect(self.sql.path)
        try:
            with db:
                return db.execute(sql).fetchall()
        finally:
            db.close()

    def test_partial(self):
        self.assertFalse(reconcile(self.ledger, self.batch, self.targets).complete)
        self.assertFalse(list(self.root.iterdir()))
        self.assertEqual(
            self.resume(budget=1).states, {"sql": "verified", "csv": "blocked"}
        )
        self.assertFalse(self.csv.directory.exists())
        trace = []
        self.assertTrue(self.resume(observer=trace.append).complete)
        self.assertEqual(trace, ["before_commit", "after_commit"])
        self.assertEqual(
            self.query("SELECT item,value FROM ms_items ORDER BY item"),
            list(self.rows.items()),
        )
        self.assertEqual(self.csv.read(self.batch.stream).rows, (("total", "2"),))
        self.assertTrue(reconcile(self.ledger, self.batch, self.targets).complete)

    def test_revoked(self):
        permissions = iter([True, False, False])
        self.assertFalse(self.resume(authorize=lambda n, s: next(permissions)).complete)
        self.assertIsNone(self.sql.read(self.batch.stream))
        self.assertFalse(self.resume(fenced=lambda: False).complete)
        self.assertFalse(self.resume(authorize=None).complete)

    def test_concurrent(self):
        trace = []
        with ThreadPoolExecutor(6) as pool:
            results = list(
                pool.map(lambda _: self.resume(observer=trace.append), range(8))
            )
        self.assertTrue(all(r.complete for r in results))
        self.assertEqual(trace.count("after_commit"), 2)
        self.assertEqual(self.query("SELECT count(*) FROM ms_versions"), [(1,)])
        self.assertEqual(len(list(self.csv.directory.glob("*.csv"))), 1)

    def test_lost_ack(self):
        publish = self.sql.publish

        def lost(*args):
            publish(*args)
            raise TimeoutError

        self.sql.publish = lost
        self.assertTrue(self.resume().complete)
        self.assertEqual(self.query("SELECT count(*) FROM ms_versions"), [(1,)])

    def test_failure_before_commit(self):
        def fail(phase):
            if phase == "before_commit":
                raise TimeoutError

        with self.assertRaises(TimeoutError):
            self.resume(observer=fail)
        self.assertIsNone(self.sql.read(self.batch.stream))
        self.assertFalse(self.resume(fenced=lambda: False).complete)
        self.assertTrue(self.resume().complete)

    def test_exit(self):
        script = """import os,sys
from pathlib import Path
from remediator.multi_sink import *
from remediator.multi_sink_local import *
root=Path(sys.argv[1])
rows={"a":"one","b":"two,\\n한글"}
batch=Batch("daily","2024-02-29","v1","rule",1,digest(rows))
targets={"sql":Target(SQLiteSink(root/"sql"),rows),"csv":Target(CsvSink(root/"csv"),{"total":"2"})}
reconcile(root/"ledger",batch,targets,apply=True,budget=2,authorize=lambda n,s:True,fenced=lambda:True,
          observer=lambda event:os._exit(17) if event=="after_commit" else None)
"""
        for _ in range(2):
            self.assertEqual(
                subprocess.run(
                    [sys.executable, "-c", script, str(self.root)],
                    check=False,
                    cwd=Path(__file__).resolve().parents[1],
                ).returncode,
                17,
            )
        self.assertFalse(reconcile(self.ledger, self.batch, self.targets).complete)
        self.assertTrue(self.resume(budget=0).complete)
        db = sqlite3.connect(self.ledger)
        self.addCleanup(db.close)
        self.assertEqual(
            db.execute("SELECT complete,verified FROM batches").fetchone(),
            (1, '["csv","sql"]'),
        )

    def test_drift(self):
        self.resume()
        self.query("UPDATE ms_items SET value='wrong'")
        next(self.csv.directory.glob("*.csv")).unlink()
        trace = []
        result = self.resume(observer=trace.append)
        self.assertEqual(result.states, {"sql": "conflict", "csv": "drift"})
        self.assertFalse(result.complete)
        self.assertEqual(trace, [])

    def test_conflicts(self):
        self.resume()
        for changed in [
            replace(self.batch, input_digest="different"),
            replace(self.batch, revision="new"),
        ]:
            with self.assertRaises(Conflict):
                reconcile(self.ledger, changed, self.targets)
        with self.assertRaises(Conflict):
            self.resume_after_remove()
        self.rows["a"] = "changed"
        with self.assertRaises(Conflict):
            self.resume()

    def resume_after_remove(self):
        reconcile(self.ledger, self.batch, {"sql": self.targets["sql"]})

    def test_empty_and_newer(self):
        self.resume()
        old = self.batch
        self.batch = replace(
            old, generation=2, input_version="v2", input_digest=digest({})
        )
        self.targets = {name: Target(t.sink, {}) for name, t in self.targets.items()}
        self.assertTrue(self.resume().complete)
        for target in self.targets.values():
            head = target.sink.read(old.stream)
            self.assertEqual((head.generation, head.rows), (2, ()))
        self.batch = old
        with self.assertRaises(Conflict):
            self.resume()
        self.ledger = self.root / "other"
        self.assertEqual(set(self.resume().states.values()), {"superseded"})

    def test_search(self):
        probe = sqlite3.connect(":memory:")
        self.addCleanup(probe.close)
        if not probe.execute(
            "SELECT sqlite_compileoption_used('ENABLE_FTS5')"
        ).fetchone()[0]:
            self.skipTest("FTS5 unavailable")
        self.sql = SQLiteSink(self.root / "search", search=True)
        self.targets = {"index": Target(self.sql, self.rows)}
        self.assertTrue(self.resume().complete)
        self.assertEqual(
            self.query("SELECT item FROM ms_items WHERE ms_items MATCH 'one'"), [("a",)]
        )

    def test_unavailable(self):
        def unavailable(stream):
            raise TimeoutError

        self.sql.read = unavailable
        self.assertEqual(self.resume().states, {"sql": "unknown", "csv": "verified"})
        self.assertFalse(self.sql.path.exists())

    @unittest.skipUnless(os.getenv("MULTI_SINK_PG_BIN"), "optional local PostgreSQL")
    def test_postgres(self):
        binaries = Path(os.environ["MULTI_SINK_PG_BIN"])
        with TemporaryDirectory(dir="/tmp") as directory:
            cluster = Path(directory) / "db"
            subprocess.run(
                [
                    binaries / "initdb",
                    "-D",
                    cluster,
                    "-U",
                    "ms",
                    "-A",
                    "trust",
                    "--no-locale",
                    "-E",
                    "UTF8",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            control = [binaries / "pg_ctl", "-D", cluster]
            port = 49152 + os.getpid() % 16000
            subprocess.run(
                [
                    *control,
                    "-l",
                    Path(directory) / "log",
                    "-o",
                    f"-h '' -k {directory} -p {port}",
                    "start",
                ],
                check=True,
            )
            try:
                pid = (cluster / "postmaster.pid").read_text().splitlines()
                self.assertEqual(pid[1], str(cluster))
                self.assertEqual(pid[3:5], [str(port), directory])
                pg = PostgresSink(directory, port, "postgres", "ms")
                self.targets["sql"] = Target(pg, self.rows)
                self.assertTrue(self.resume().complete)
                self.assertTrue(self.resume(budget=0).complete)
                self.assertEqual(dict(pg.read(self.batch.stream).rows), self.rows)
                self.test_empty_and_newer()
            finally:
                subprocess.run([*control, "stop"], check=True)
