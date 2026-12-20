"""Opt-in local snapshot collection. See docs/incremental.md for trust boundaries."""

import hashlib
import json
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Callable, Mapping


@dataclass(frozen=True, repr=False)
class Plan:
    source: str
    job: str
    window: str
    run_id: str
    snapshot: str
    query_version: str
    schema_version: str
    columns: tuple[tuple[str, str], ...]
    key: tuple[str, ...]
    max_attempts: int
    deadline: int  # exclusive Unix seconds

    def __post_init__(self):
        names = [name for name, _ in self.columns]
        labels = (self.source, self.job, self.window, self.run_id, self.snapshot,
                  self.query_version, self.schema_version, *names, *self.key)
        if (not all(type(x) is str and x.strip() for x in labels)
                or type(self.columns) is not tuple or type(self.key) is not tuple
                or any(type(pair) is not tuple or pair[1] not in ("int", "str")
                       for pair in self.columns)
                or not self.key or not set(self.key) <= set(names)
                or len(set(names)) != len(names) or len(set(self.key)) != len(self.key)
                or any(type(n) is not int or n <= 0 for n in (self.max_attempts, self.deadline))):
            raise ValueError("invalid collection plan")


@dataclass(frozen=True, repr=False)
class Page:
    snapshot: str
    rows: tuple[Mapping[str, int | str], ...]
    next_cursor: str | None  # None means EOF


class ExpiredCursor(Exception):
    """Raise from the adapter if a stored cursor can no longer be replayed."""


@dataclass(frozen=True, repr=False)
class Source:
    current_snapshot: Callable[[Plan], str]
    fetch: Callable[[Plan, str | None], Page]
    allowed: Callable[[Plan], bool]


@dataclass(frozen=True)
class Result:
    status: str
    reason: str = ""
    pages: int = 0
    attempts: int = 0
    count: int = 0
    rows: tuple[dict, ...] = field(default=(), repr=False)


_SCHEMA = (
    "CREATE TABLE progress (id INTEGER PRIMARY KEY CHECK(id=1), scope TEXT, "
    "snapshot TEXT, shape TEXT, budget TEXT, attempts INTEGER, pages INTEGER, "
    "cursor TEXT, tip TEXT, checksum TEXT)",
    "CREATE TABLE receipts (page INTEGER PRIMARY KEY, incoming TEXT, outgoing TEXT, "
    "size INTEGER, digest TEXT)",
    "CREATE TABLE landing (page INTEGER, position INTEGER, payload TEXT, "
    "PRIMARY KEY(page, position))",
)


def _encode(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _digest(*data):
    return hashlib.sha256(_encode(data).encode("ascii")).hexdigest()


def _identity(p):
    return (_digest(p.source, p.job, p.window, p.run_id, p.query_version),
            _digest(p.snapshot), _digest(p.schema_version, p.columns, p.key),
            _digest(p.max_attempts, p.deadline))


class _Hold(Exception):
    pass


def _require(ok, reason):
    if not ok:
        raise _Hold(reason)


@dataclass
class _Prefix:
    attempts: int = 0
    pages: int = 0
    cursor: str | None = None
    tip: str = ""
    last: tuple | None = None
    seen: set = field(default_factory=set)
    rows: list = field(default_factory=list)

    def result(self, status, reason=""):
        return Result(status, reason, self.pages, self.attempts, len(self.rows),
                      tuple(self.rows) if status == "complete" else ())

    def save(self, db, identity):
        values = (*identity, self.attempts, self.pages, self.cursor, self.tip)
        db.execute("INSERT OR REPLACE INTO progress VALUES (1,?,?,?,?,?,?,?,?,?)",
                   (*values, _digest(*values)))

    def advance(self, plan, rows, outgoing):
        if outgoing is not None:
            _require(type(outgoing) is str and outgoing, "invalid_cursor")
            _require(outgoing not in self.seen, "repeated_cursor")
            self.seen.add(outgoing)
        last = self.last
        for row in rows:
            _require(len(row) == len(plan.columns) and all(
                name in row and type(row[name]) is (int if kind == "int" else str)
                for name, kind in plan.columns), "row_schema")
            key = tuple(row[name] for name in plan.key)
            _require(key != last, "key_tie")
            _require(last is None or key > last, "late_key")
            last = key
        self.pages += 1
        self.tip = _digest(self.tip, self.pages, self.cursor, outgoing, rows)
        self.cursor = outgoing
        self.last = last
        self.rows.extend(rows)


def _verify(db, plan, identity, prefix):
    schema = db.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY rowid")
    _require(tuple(sql for sql, in schema) == _SCHEMA, "storage_schema")
    state = db.execute("SELECT * FROM progress WHERE id=1").fetchone()
    _require(state, "missing_progress")
    for actual, wanted, reason in zip(state[1:5], identity, (
            "wrong_run_or_query", "snapshot_changed", "schema_changed", "limits_changed")):
        _require(actual == wanted, reason)
    attempts, pages, cursor, tip, checksum = state[5:]
    _require(type(attempts) is int and type(pages) is int and
             0 <= attempts <= plan.max_attempts, "invalid_progress")
    if checksum == _digest(*state[1:-1]):
        prefix.attempts = attempts
    prefix.tip = _digest(identity)
    records = iter(db.execute("SELECT * FROM landing ORDER BY page, position"))
    for number, incoming, outgoing, size, digest in db.execute(
            "SELECT * FROM receipts ORDER BY page"):
        _require(number == prefix.pages + 1 and incoming == prefix.cursor
                 and (number == 1 or incoming is not None), "receipt_gap")
        _require(type(size) is int and size >= 0, "receipt_damage")
        batch = []
        for position in range(size):
            item = next(records, None)
            _require(item and item[:2] == (number, position), "partial_landing")
            try:
                row = json.loads(item[2])
            except (TypeError, ValueError):
                raise _Hold("landing_damage") from None
            _require(type(row) is dict and _encode(row) == item[2], "landing_damage")
            batch.append(row)
        _require(digest == _digest(prefix.tip, number, incoming, outgoing, batch),
                 "receipt_or_value_damage")
        prefix.advance(plan, batch, outgoing)
    _require(next(records, None) is None, "unreceipted_rows")
    _require(pages <= prefix.pages, "checkpoint_ahead")
    _require(pages >= prefix.pages, "checkpoint_behind")
    _require(cursor == prefix.cursor and tip == prefix.tip, "checkpoint_mismatch")
    _require(checksum == _digest(*state[1:-1]) and attempts >= pages, "invalid_progress")


@contextmanager
def _connection(path, write, create):
    path = Path(path).absolute()
    if create:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)

    with closing(sqlite3.connect(path.as_uri() + ("?mode=rw" if write else "?mode=ro"),
                                 uri=True, timeout=0, isolation_level=None)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        if write:
            db.execute("PRAGMA synchronous=FULL")
            _require(db.execute("PRAGMA journal_mode").fetchone()[0] == "delete",
                     "storage_mode")
        yield db


def _gate(plan, source):
    _require(time.time() < plan.deadline, "deadline")
    _require(source.allowed(plan) is True, "stopped")
    _require(source.current_snapshot(plan) == plan.snapshot, "snapshot_changed")
    _require(time.time() < plan.deadline, "deadline")


def collect(path: Path, plan: Plan, registry: Mapping[str, Source] | None = None,
            *, write: bool = False, create: bool = False) -> Result:
    """Inspect by default. Explicit create starts a new, exclusive local run."""
    prefix = _Prefix()
    if write is not True and (write is not False or create):
        return prefix.result("held", "write_required")
    identity = _identity(plan)
    phase = "storage"
    try:
        if write:
            source = (registry or {}).get(plan.source)
            _require(isinstance(source, Source), "unregistered")
            if create:
                phase = "adapter"
                _gate(plan, source)
                phase = "storage"
        with _connection(path, write, create) as db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if create:
                for statement in _SCHEMA:
                    db.execute(statement)
                prefix.tip = _digest(identity)
                prefix.save(db, identity)
                before = prefix.result("held", "commit_unknown")
                phase = "commit_unknown"
                db.commit()
                phase = "storage"
                db.execute("BEGIN IMMEDIATE")
            _verify(db, plan, identity, prefix)
            if write and prefix.pages and prefix.cursor is None:
                phase = "adapter"
                _gate(plan, source)
            version = db.execute("PRAGMA data_version").fetchone()
            initial_pages = prefix.pages
            while not prefix.pages or prefix.cursor is not None:
                if not write:
                    return prefix.result("ready")
                _require(prefix.attempts < plan.max_attempts, "budget")
                phase = "adapter"
                _gate(plan, source)
                phase = "storage"
                before = prefix.result("held", "commit_unknown")
                prefix.attempts += 1
                prefix.save(db, identity)
                phase = "commit_unknown"
                db.commit()
                phase = "storage"
                # Fence the reservation gap before calling the reader.
                db.execute("BEGIN IMMEDIATE")
                _require(db.execute("PRAGMA data_version").fetchone() == version, "superseded")
                phase = "adapter"
                _gate(plan, source)
                page = source.fetch(plan, prefix.cursor)
                _require(type(page) is Page and page.snapshot == plan.snapshot,
                         "snapshot_changed")
                _require(type(page.rows) is tuple and
                         all(isinstance(row, Mapping) for row in page.rows), "row_schema")
                rows = [dict(row) for row in page.rows]
                incoming = prefix.cursor
                before = prefix.result("held", "commit_unknown")
                prefix.advance(plan, rows, page.next_cursor)
                phase = "commit_unknown"
                db.executemany("INSERT INTO landing VALUES (?,?,?)",
                               ((prefix.pages, i, _encode(row)) for i, row in enumerate(rows)))
                db.execute("INSERT INTO receipts VALUES (?,?,?,?,?)",
                           (prefix.pages, incoming, prefix.cursor, len(rows), prefix.tip))
                prefix.save(db, identity)
                try:
                    _gate(plan, source)
                except _Hold as exc:
                    return replace(before, reason=str(exc))
                except Exception:
                    return replace(before, reason="adapter")
                db.commit()
                phase = "storage"
                if prefix.cursor is not None:
                    db.execute("BEGIN IMMEDIATE")
                    _require(db.execute("PRAGMA data_version").fetchone() == version, "superseded")
            if prefix.pages != initial_pages:
                db.execute("BEGIN")
                verified = _Prefix()
                _verify(db, plan, identity, verified)
                _require(verified.tip == prefix.tip and verified.cursor is None,
                         "checkpoint_mismatch")
                return verified.result("complete")
            return prefix.result("complete")
    except _Hold as exc:
        return prefix.result("held", str(exc))
    except ExpiredCursor:
        return prefix.result("held", "expired_cursor")
    except FileExistsError:
        return prefix.result("held", "already_exists")
    except Exception as exc:
        if phase == "storage" and isinstance(exc, sqlite3.OperationalError) and "locked" in str(exc):
            return prefix.result("held", "busy")
        if phase == "commit_unknown":
            return before
        return prefix.result("held", phase)
