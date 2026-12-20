"""Local append-only destinations for multi_sink.reconcile."""

import csv
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from .multi_sink import Snapshot


def _check(actual, previous, wanted):
    if actual != previous or (actual and actual.generation >= wanted.generation):
        raise ValueError("head changed")


class CsvSink:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.identity = "csv:" + str(self.directory)

    def read(self, stream):
        try:
            files = [
                p
                for p in self.directory.iterdir()
                if p.name.startswith(stream + "-") and p.suffix == ".csv"
            ]
        except FileNotFoundError:
            return None
        if not files:
            return None
        latest = max(files, key=lambda f: int(f.stem.split("-")[-1]))
        with latest.open(encoding="utf8", newline="") as source:
            reader = csv.reader(source, strict=True)
            key, version, token = next(reader)
            if latest.name != f"{key}-{int(version)}.csv" or next(reader) != [
                "key",
                "value",
            ]:
                raise ValueError("invalid CSV header")
            return Snapshot(key, int(version), token, tuple((k, v) for k, v in reader))

    def publish(self, expected, previous, guard):
        import fcntl

        self.directory.mkdir(parents=True, exist_ok=True)
        with (self.directory / ".publish").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            final = self.directory / f"{expected.stream}-{expected.generation}.csv"
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf8", newline="", dir=self.directory
            ) as tmp:
                writer = csv.writer(tmp)
                writer.writerow([expected.stream, expected.generation, expected.token])
                writer.writerow(["key", "value"])
                writer.writerows(expected.rows)
                tmp.flush()
                os.fsync(tmp.fileno())
                _check(self.read(expected.stream), previous, expected)
                guard()
                os.link(tmp.name, final)
                fd = os.open(self.directory, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)


class SQLiteSink:
    """Dedicated SQLite database, optionally with an independent FTS5 collection."""

    postgres = False

    def __init__(self, path, *, search=False):
        self.path = Path(path).resolve()
        self.search = search
        self.identity = ("fts:" if search else "sqlite:") + str(self.path)

    def connect(self, write):
        if write:
            return sqlite3.connect(self.path, timeout=30)
        return sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)

    def _sql(self, statement):
        return statement.replace("?", "%s") if self.postgres else statement

    def _read(self, cur, stream):
        cur.execute(
            self._sql(
                "SELECT generation,token FROM ms_versions WHERE stream=? ORDER BY generation DESC LIMIT 1"
            ),
            (stream,),
        )
        head = cur.fetchone()
        if not head:
            return None
        version, token = head
        cur.execute(
            self._sql(
                "SELECT item,value FROM ms_items WHERE stream=? AND generation=?"
            ),
            (stream, version),
        )
        return Snapshot(stream, version, token, tuple(sorted(cur.fetchall())))

    def read(self, stream):
        if not self.postgres and not self.path.exists():
            return None
        with closing(self.connect(False)) as db, closing(db.cursor()) as cur:
            if self.postgres:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute("SELECT to_regclass('ms_versions')")
            else:
                cur.execute("BEGIN")
                cur.execute("SELECT name FROM sqlite_master WHERE name='ms_versions'")
            if not (cur.fetchone() or [None])[0]:
                return None
            return self._read(cur, stream)

    def publish(self, expected, previous, guard):
        with closing(self.connect(True)) as db, closing(db.cursor()) as cur:
            if self.postgres:
                cur.execute("SELECT pg_advisory_xact_lock(19027391)")
            else:
                cur.execute("BEGIN IMMEDIATE")
            cur.execute("""CREATE TABLE IF NOT EXISTS ms_versions(
                stream TEXT,generation BIGINT,token TEXT,PRIMARY KEY(stream,generation))""")
            if self.search:
                cur.execute(
                    "CREATE VIRTUAL TABLE IF NOT EXISTS ms_items USING fts5(stream UNINDEXED,generation UNINDEXED,item,value)"
                )
            else:
                cur.execute("""CREATE TABLE IF NOT EXISTS ms_items(
                    stream TEXT,generation BIGINT,item TEXT,value TEXT,PRIMARY KEY(stream,generation,item))""")
            _check(self._read(cur, expected.stream), previous, expected)
            key = (expected.stream, expected.generation)
            cur.execute(
                self._sql("INSERT INTO ms_versions VALUES(?,?,?)"),
                key + (expected.token,),
            )
            if expected.rows:
                cur.executemany(
                    self._sql("INSERT INTO ms_items VALUES(?,?,?,?)"),
                    [key + row for row in expected.rows],
                )
            guard()
            db.commit()


class PostgresSink(SQLiteSink):
    """Dedicated local database with a fixed search path and fresh connections."""

    postgres = True
    search = False

    def __init__(self, socket_dir, port, database, user):
        self.host = str(Path(socket_dir).resolve())
        if "," in self.host or "=" in database or "://" in database:
            raise ValueError("expected one local socket and a plain database name")
        self.port = int(port)
        self.database = database
        self.user = user
        self.identity = f"postgres:{self.host}:{self.port}/{database}"

    def connect(self, write):
        import psycopg2

        return psycopg2.connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            connect_timeout=5,
            options="-c search_path=public -c statement_timeout=10000",
        )
