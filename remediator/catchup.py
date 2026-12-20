"""Durable daily inventory and conditional repair for a dedicated local SQLite store."""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from . import source as proof

Rows = tuple[tuple[str, int], ...]
DAY = timedelta(days=1)


def _date(value):
    d = date.fromisoformat(value)
    if d.isoformat() != value:
        raise ValueError("expected YYYY-MM-DD")
    return d


def _text(value):
    if type(value) is not str or not value.strip() or "\0" in value:
        raise ValueError("invalid identifier")
    return value


def _digest(*values):
    return sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class Source:
    """Complete business-day replacement, including explicit zero rows."""
    day: str
    arrived: str
    generation: int
    input_version: str
    rows: Rows
    row_arrivals: tuple[str, ...] = ()

    def digest(self, job: str, revision: str) -> str:
        _date(self.day)
        _date(self.arrived)
        if type(self.generation) is not int or self.generation < 1:
            raise ValueError("expected positive generation")
        if (type(self.rows) is not tuple or any(
                type(pair) is not tuple or len(pair) != 2 or type(pair[1]) is not int
                or not -(2**63) <= pair[1] < 2**63
                for pair in self.rows)
                or sorted({_text(k) for k, _ in self.rows}) != [k for k, _ in self.rows]):
            raise ValueError("expected sorted unique keys with integer amounts")
        if type(self.row_arrivals) is not tuple or (self.row_arrivals and (
                len(self.row_arrivals) != len(self.rows)
                or any(_date(d) > _date(self.arrived) for d in self.row_arrivals))):
            raise ValueError("expected one arrival per row by snapshot arrival")
        return _digest(job, revision, self.day, self.arrived, self.generation,
                       _text(self.input_version), self.rows, self.row_arrivals)


@dataclass(frozen=True)
class Output:
    job: str
    kind: str
    partition: str
    input_version: str
    revision: str
    through: str
    rows: Rows

    @property
    def scope(self):
        return self.job, self.kind, self.partition, self.input_version, self.revision


@dataclass(frozen=True)
class Change:
    expected: Output
    previous: Output | None
    reason: str


@dataclass(frozen=True)
class Plan:
    store_id: str
    epoch: int
    as_of: str
    days: tuple[tuple[str, str], ...]
    latest: tuple[Source, ...]
    collected_through: str | None
    verified_through: str | None
    expected: tuple[Output, ...]
    changes: tuple[Change, ...]
    blocked: tuple[tuple[str, str], ...]

    @property
    def changed_days(self) -> list[str]:
        """Daily partitions for recovery_flow.impact or reprocessing_plan.plan."""
        return sorted({c.expected.partition for c in self.changes
                       if c.expected.kind in ("detail", "daily")})


def _schema():
    yield "CREATE TABLE identity(id TEXT, job TEXT, revision TEXT, epoch INTEGER)"
    yield "CREATE TABLE calendar(day TEXT PRIMARY KEY, state TEXT)"
    yield """CREATE TABLE source(day TEXT, arrived TEXT, generation INTEGER,
             version TEXT, payload TEXT, digest TEXT,
             PRIMARY KEY(day,generation), UNIQUE(day,version))"""
    for op in ("UPDATE", "DELETE"):
        yield (f"CREATE TRIGGER immutable_{op} BEFORE {op} ON source "
               "BEGIN SELECT RAISE(ABORT,'immutable source'); END")
    yield """CREATE TABLE reference(kind TEXT, partition TEXT, digest TEXT,
             PRIMARY KEY(kind,partition))"""
    yield """CREATE TABLE publication(kind TEXT, partition TEXT, version TEXT,
             through TEXT, PRIMARY KEY(kind,partition))"""
    yield """CREATE TABLE result(kind TEXT, partition TEXT, item TEXT, amount INTEGER,
             PRIMARY KEY(kind,partition,item),
             FOREIGN KEY(kind,partition) REFERENCES publication ON DELETE CASCADE)"""
    for table in ("calendar", "source", "publication", "result", "reference"):
        for op in ("INSERT", "UPDATE", "DELETE"):
            yield (f"CREATE TRIGGER track_{table}_{op} AFTER {op} ON {table} "
                   "BEGIN UPDATE identity SET epoch=epoch+1; END")


@contextmanager
def _connection(path, write=False):
    path = Path(path)
    if path != path.resolve() or not path.is_file():
        raise ValueError("expected canonical dedicated database path")
    mode = "rw" if write else "ro"
    with closing(sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield db


def _identity(db):
    allowed = {(s,) for s in _schema()}
    actual = set(db.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL"))
    if actual not in (allowed, allowed | {(proof.SCHEMA,)}):
        raise ValueError("unapproved schema")
    identity, = db.execute("SELECT * FROM identity")
    return identity


def initialize(path: Path, job: str, revision: str, start: str) -> None:
    """Provision a new store. Start is the first day in the calculation universe."""
    _date(start)
    _text(job)
    _text(revision)
    if path != path.resolve():
        raise ValueError("expected canonical path")
    path.touch(exist_ok=False, mode=0o600)
    with _connection(path, True) as db:
        for sql in _schema():
            db.execute(sql)
        db.execute("INSERT INTO identity VALUES(?,?,?,0)", (uuid4().hex, job, revision))
        db.execute("INSERT INTO calendar VALUES(?, 'missing')", (start,))


def advance(path: Path, as_of: str, *, states: dict[str, str] | None = None) -> None:
    """Extend a contiguous schedule. Explicit states persist until changed or supplied."""
    end = _date(as_of)
    with _connection(path, True) as db:
        _identity(db)
        first, last = db.execute("SELECT min(day), max(day) FROM calendar").fetchone()
        if as_of < last:
            raise ValueError("calendar regression")
        current = _date(last)
        while current < end:
            current += DAY
            db.execute("INSERT INTO calendar VALUES(?, 'missing')", (current.isoformat(),))
        for day, state in (states or {}).items():
            _date(day)
            if state == "off" and _protected(db) and db.execute(
                    "SELECT 1 FROM source_checks WHERE stream=?", (day,)).fetchone():
                raise ValueError("cannot discard observed day")
            if (not first <= day <= as_of or state not in ("off", "pending", "missing", "error")
                    or (state == "off" and db.execute(
                        "SELECT 1 FROM source WHERE day=?", (day,)).fetchone())):
                raise ValueError("invalid schedule override")
            db.execute("UPDATE calendar SET state=? WHERE day=? AND state<>?", (state, day, state))


def register(path: Path, source: Source, *, verified_digest: str) -> None:
    """Record independently verified evidence, never overwrite an earlier generation."""
    with _connection(path, True) as db:
        _, job, revision, _ = _identity(db)
        if _protected(db):
            raise ValueError("independent evidence required")
        _register(db, source, verified_digest, job, revision)


def _protected(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE name='source_checks'").fetchone())


def _register(db, source, verified_digest, job, revision):
    if source.digest(job, revision) != verified_digest:
        raise ValueError("unverified input")
    state = db.execute("SELECT state FROM calendar WHERE day=?", (source.day,)).fetchone()
    if (not state or state == ("off",)
            or source.arrived > db.execute("SELECT max(day) FROM calendar").fetchone()[0]):
        raise ValueError("outside calendar")
    latest = db.execute("SELECT generation,digest FROM source WHERE day=? "
                        "ORDER BY generation DESC LIMIT 1", (source.day,)).fetchone()
    if latest == (source.generation, verified_digest):
        return
    if latest and latest[0] >= source.generation:
        raise ValueError("stale or conflicting source")
    db.execute("INSERT INTO source VALUES(?,?,?,?,?,?)",
               (source.day, source.arrived, source.generation, source.input_version,
                json.dumps((source.rows, source.row_arrivals)), verified_digest))
    db.execute("UPDATE calendar SET state='ready' WHERE day=?", (source.day,))


def _read(db, output):
    key = output.kind, output.partition
    meta = db.execute("SELECT version,through FROM publication WHERE kind=? AND partition=?",
                      key).fetchone()
    rows = tuple(db.execute("SELECT item,amount FROM result WHERE kind=? AND partition=? "
                            "ORDER BY item", key))
    if not meta:
        if rows:
            raise ValueError("orphan result")
        return None
    return replace(output, input_version=meta[0], through=meta[1], rows=rows)


def read(path: Path, output: Output) -> Output | None:
    """Open an independent consumer snapshot."""
    with _connection(path) as db:
        _, job, revision, _ = _identity(db)
        if (job, revision) != (output.job, output.revision):
            raise ValueError("wrong consumer scope")
        return _read(db, output)


def _reference(output):
    return _digest(output.scope, output.through, output.rows)


def _total(values):
    amount = sum(values)
    if not -(2**63) <= amount < 2**63:
        raise OverflowError("total outside SQLite integer range")
    return amount


def _plan(db):
    store, job, revision, epoch = _identity(db)
    calendar = dict(db.execute("SELECT * FROM calendar ORDER BY day"))
    days = list(calendar)
    sources = {}
    for day, arrived, generation, version, payload, digest in db.execute(
            "SELECT * FROM source ORDER BY generation"):
        rows, arrivals = json.loads(payload)
        source = Source(day, arrived, generation, version,
                        tuple(tuple(row) for row in rows), tuple(arrivals))
        if source.digest(job, revision) != digest or calendar.get(day) in (None, "off"):
            raise ValueError("damaged source")
        sources[day] = source

    latest = tuple(sources[d] for d in days if d in sources)
    if _protected(db):
        accepted = {r.scope.day: r.scope for r in proof.history(db) if r.ok}
        for day, state in calendar.items():
            src = sources.get(day)
            if state == "ready" and src and accepted.get(day) != proof.Scope(
                    job, day, src.input_version, revision, src.generation):
                calendar[day] = "pending"
    sources = {s.day: s for s in latest if calendar[s.day] == "ready"}
    totals = {}
    expected, changes, blocked, states = [], [], [], []
    collected = verified = None
    collecting = verifying = True

    def check(kind, part, through, inputs):
        if any(d not in sources for d in inputs):
            blocked.append((kind, part))
            return
        if kind in ("detail", "daily"):
            version = sources[part].input_version
        else:
            version = _digest([(d, sources[d].input_version) for d in inputs], through)
        output = Output(job, kind, part, version, revision, through, ())
        previous = _read(db, output)
        if kind == "detail":
            rows = sources[part].rows
        else:
            # Reuse a total only when its complete consumer row still matches
            # the independent calculation fingerprint for these exact inputs.
            ref = db.execute("SELECT digest FROM reference WHERE kind=? AND partition=?",
                             (kind, part)).fetchone()
            if (previous and previous.input_version == version and previous.through == through
                    and ref == (_reference(previous),)):
                rows = previous.rows
            elif kind == "daily":
                rows = (("total", _total(v for _, v in sources[part].rows)),)
            else:
                rows = (("total", _total(totals[d] for d in inputs)),)
            if kind == "daily":
                totals[part] = rows[0][1]
        output = replace(output, rows=rows)
        expected.append(output)
        if previous != output:
            reason = ("missing" if previous is None else
                      "changed" if previous.input_version != version else "error")
            changes.append(Change(output, previous, reason))

    month = []
    for i, day in enumerate(days):
        if day.endswith("-01"):
            month = []
        state = calendar[day]
        if state == "ready" and day not in sources:
            raise ValueError("lost source")
        before = len(changes), len(blocked)
        if state != "off":
            month.append(day)
            check("detail", day, day, [day])
            check("daily", day, day, [day])
            check("rolling7", day, day, [d for d in days[max(0, i-6):i+1]
                                        if calendar[d] != "off"])
        if month and (day == days[-1] or days[i+1][:7] != day[:7]):
            check("monthly", day[:7] + "-01", day, month)
        if state == "ready":
            state = ("corrected" if sources[day].generation > 1 else
                     "ready" if sources[day].rows else "empty")
        states.append((day, state))
        collecting &= day in sources or state == "off"
        verifying &= collecting and before == (len(changes), len(blocked))
        if collecting:
            collected = day
        if verifying:
            verified = day
    return Plan(store, epoch, days[-1], tuple(states), latest, collected, verified,
                tuple(expected), tuple(changes), tuple(blocked))


def plan(path: Path) -> Plan:
    with _connection(path) as db:
        return _plan(db)


def publish(outputs: tuple[Output, ...], *, verify: Callable[[Output], Output | None],
            write: Callable[[Output], None] | None = None) -> tuple[Output, ...]:
    """Check every derivable partition for one external consumer. Return unresolved outputs."""
    unresolved = []
    for output in outputs:
        if verify(output) == output:
            continue
        if write is not None:
            write(output)
            if verify(output) == output:
                continue
        unresolved.append(output)
    return tuple(unresolved)


def repair(path: Path, reviewed: Plan, *, approved_store: str | None = None,
           observer: Callable[[str], None] = lambda _: None) -> Plan:
    """Apply exactly a reviewed diff under a writer lock, then return fresh consumer evidence."""
    if approved_store is None:
        return plan(path)
    with _connection(path, True) as db:
        current = _plan(db)
        if approved_store != current.store_id or current != reviewed:
            raise ValueError("unapproved store or stale plan")
        if not current.changes:
            return current
        for change in current.changes:
            out = change.expected
            key = out.kind, out.partition
            db.execute("DELETE FROM publication WHERE kind=? AND partition=?", key)
            db.execute("INSERT INTO publication VALUES(?,?,?,?)",
                       (*key, out.input_version, out.through))
            db.executemany("INSERT INTO result VALUES(?,?,?,?)",
                           ((*key, k, v) for k, v in out.rows))
            if out.kind != "detail":
                db.execute("INSERT OR REPLACE INTO reference VALUES(?,?,?)",
                           (*key, _reference(out)))
            observer("after_partition")
        observer("before_commit")
    observer("after_commit")
    return plan(path)
