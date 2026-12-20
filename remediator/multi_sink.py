"""Reconcile complete daily snapshots across independently committed stores."""

import hashlib
import json
import sqlite3
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Protocol

from . import source as proof


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def _name(value):
    if type(value) is not str or not value.strip() or "\0" in value:
        raise ValueError("expected nonempty text")
    value.encode()
    return value


@dataclass(frozen=True)
class Batch:
    job: str
    partition: str
    input_version: str
    revision: str
    generation: int
    input_digest: str

    def __post_init__(self):
        for value in (self.job, self.input_version, self.revision, self.input_digest):
            _name(value)
        if date.fromisoformat(self.partition).isoformat() != self.partition:
            raise ValueError("expected YYYY-MM-DD")
        if type(self.generation) is not int or not 0 < self.generation < 2**63:
            raise ValueError("invalid generation")

    @property
    def stream(self):
        return digest([self.job, self.partition])

    @property
    def key(self):
        return digest([self.stream, self.input_version, self.revision])


Rows = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Snapshot:
    stream: str
    generation: int
    token: str
    rows: Rows


class Sink(Protocol):
    identity: str

    def read(self, stream: str) -> Snapshot | None:
        """Read latest consumer-visible data. Raise on uncertainty."""
        ...

    def publish(
        self, expected: Snapshot, previous: Snapshot | None, guard: Callable[[], None]
    ) -> None:
        """Compare under exclusion, call guard and commit only if still current."""
        ...


@dataclass(frozen=True)
class Target:
    sink: Sink
    values: Mapping[str, str]


@dataclass(frozen=True)
class Result:
    complete: bool
    states: dict[str, str]
    manifest: str
    source_check: proof.Check | None = None
    outstanding: tuple[proof.Check, ...] = ()


class Conflict(ValueError):
    """Scope changed or generation already reserved."""


class RecoveryStop(Exception):
    """Stop the whole pass when a shared recovery constraint fails."""


class _Denied(Exception):
    pass


def _plan(batch, targets):
    if not targets:
        raise ValueError("no targets")
    specs = {}
    rows = {}
    for name, target in targets.items():
        _name(name)
        items = []
        for k, v in target.values.items():
            if type(v) is not str or "\0" in v:
                raise ValueError("invalid value")
            v.encode()
            items.append((_name(k), v))
        rows[name] = tuple(sorted(items))
        specs[name] = (_name(target.sink.identity), digest(rows[name]))
    if len({x[0] for x in specs.values()}) != len(specs):
        raise ValueError("duplicate destination")
    manifest = encode([vars(batch), specs])
    return manifest, {
        name: Snapshot(batch.stream, batch.generation, digest([manifest, name]), data)
        for name, data in rows.items()
    }


def _inspect(sink, wanted, verified):
    actual = sink.read(wanted.stream)
    if actual == wanted:
        return "verified", actual
    if actual is not None:
        if actual.stream != wanted.stream or actual.generation == wanted.generation:
            return "conflict", actual
        if actual.generation > wanted.generation:
            return "superseded", actual
    return ("drift" if verified else "pending"), actual


def reconcile(
    ledger: Path,
    batch: Batch,
    targets: Mapping[str, Target],
    *,
    apply: bool = False,
    authorize: Callable[[str, Snapshot], bool] | None = None,
    fenced: Callable[[], bool] | None = None,
    budget: int = 0,
    observer: Callable[[str], None] | None = None,
) -> Result:
    """Serialize cooperating writers. A successful read-only check requires a prior receipt."""
    return _reconcile(
        ledger, batch, targets, apply, authorize, fenced, budget, observer
    )


def reconcile_source(
    ledger: Path,
    scope: proof.Scope,
    received: proof.Rows,
    evidence: proof.Evidence | None,
    sinks: Mapping[str, Sink],
    *,
    observed: bool = True,
    transform: Callable[
        [tuple[tuple[str, str | int], ...]], Mapping[str, Mapping[str, str]]
    ]
    | None = None,
    apply: bool = False,
    authorize: Callable[[str, Snapshot], bool] | None = None,
    fenced: Callable[[], bool] | None = None,
    budget: int = 0,
    observer: Callable[[str], None] | None = None,
) -> Result:
    """Verify one full replacement and derive every target from the same verified tuple."""
    rows = tuple((k, v) for k, v in received)
    check = proof.compare(scope, rows, evidence, observed=observed)
    batch = Batch(
        scope.job,
        scope.day,
        scope.input_version,
        scope.revision,
        scope.generation,
        digest(sorted(rows)) if check.ok else "unverified",
    )
    sinks = dict(sinks)
    if not sinks:
        raise ValueError("no sinks")

    def project():
        if transform is None:
            values = {k: str(v) for k, v in rows}
            outputs = dict.fromkeys(sinks, values)
        else:
            outputs = dict(transform(tuple(sorted(rows))))
        if outputs.keys() != sinks.keys():
            raise ValueError("expected one output per destination")
        return {name: Target(sink, outputs[name]) for name, sink in sinks.items()}

    return _reconcile(
        ledger,
        batch,
        sinks,
        apply,
        authorize,
        fenced,
        budget,
        observer,
        check,
        evidence,
        project,
    )


def _reconcile(
    ledger,
    batch,
    targets,
    apply,
    authorize,
    fenced,
    budget,
    observer,
    check_source=None,
    evidence=None,
    project=None,
    *,
    daily_sweep=False,
):
    targets = dict(targets)
    if check_source is None:
        manifest, plan = _plan(batch, targets)
    if type(budget) is not int or budget < 0 or type(apply) is not bool:
        raise ValueError("invalid apply or budget")
    path = Path(ledger).resolve()
    if apply:
        connection = sqlite3.connect(path, timeout=30)
    elif path.exists():
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    else:
        connection = sqlite3.connect(":memory:")
    with closing(connection) as db:
        if (
            apply
            or not db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='batches'"
            ).fetchone()
        ):
            if not apply and path.exists():
                raise Conflict("unknown ledger")
            db.execute("""CREATE TABLE IF NOT EXISTS batches(
                id TEXT PRIMARY KEY, stream TEXT, generation INTEGER, manifest TEXT,
                verified TEXT DEFAULT '[]', complete INTEGER DEFAULT 0,
                UNIQUE(stream,generation))""")

        def outstanding():
            return tuple(r for r in proof.history(db, batch.job) if not r.ok)

        def status():
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='source_checks'"
            ).fetchone():
                return db.execute(
                    "SELECT generation,seal,ok FROM source_checks WHERE stream=?",
                    (batch.stream,),
                ).fetchone()

        if check_source is not None:
            db.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
            if apply and (not fenced or fenced() is not True):
                raise PermissionError("inactive source fence")
            latest = db.execute(
                "SELECT max(generation) FROM batches WHERE stream=?", (batch.stream,)
            ).fetchone()[0]
            if latest and latest > batch.generation:
                check_source = proof.Check(check_source.scope, "stale_delivery")
            else:
                check_source = proof.record(
                    db, batch.stream, check_source, evidence, apply
                )
            if not check_source.ok or status() != (batch.generation, evidence.seal, 1):
                pending = outstanding()
                db.commit()
                return Result(
                    False,
                    {name: "source_blocked" for name in targets},
                    "",
                    check_source,
                    pending,
                )
            targets = project()
            manifest, plan = _plan(batch, targets)

        def begin():
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
            required = status()
            if required is not None and (
                check_source is None or required != (batch.generation, evidence.seal, 1)
            ):
                raise Conflict("source verification required or superseded")
            row = db.execute(
                "SELECT manifest,verified,complete FROM batches WHERE id=?",
                (batch.key,),
            ).fetchone()
            if row and row[0] != manifest:
                raise Conflict("batch manifest changed")
            latest = db.execute(
                "SELECT max(generation) FROM batches WHERE stream=?", (batch.stream,)
            ).fetchone()[0]
            if not row and latest == batch.generation:
                raise Conflict("generation occupied")
            if latest and latest > batch.generation:
                raise Conflict("newer generation reserved")
            return (set(json.loads(row[1])), bool(row[2])) if row else (set(), False)

        verified, receipt = begin()
        if daily_sweep and apply and receipt:
            # A daily close makes a separate physical verification pass under
            # the same writer exclusion. A receipt only skips the write pass.
            return Result(False, {}, manifest)
        if apply:
            db.execute(
                "INSERT OR IGNORE INTO batches(id,stream,generation,manifest) VALUES(?,?,?,?)",
                (batch.key, batch.stream, batch.generation, manifest),
            )
        if apply or not daily_sweep:
            db.commit()
        states = {}

        def inspect(name):
            try:
                return _inspect(targets[name].sink, plan[name], name in verified)
            except RecoveryStop:
                raise
            except Exception:  # noqa: BLE001 - isolate adapter failures
                return "unknown", None

        if daily_sweep and not apply:
            # Inspect every live destination once, inside this ledger read
            # transaction. There is no mutation here to check a second time.
            states = {name: inspect(name)[0] for name in plan}
            ok = receipt and all(s == "verified" for s in states.values())
            return Result(ok, states, manifest)

        for name, wanted in plan.items():
            verified, _ = begin()
            state, previous = inspect(name)
            if apply and state == "pending":

                def check(name=name, wanted=wanted):
                    if (
                        budget <= 0
                        or not fenced
                        or fenced() is not True
                        or not authorize
                        or authorize(name, wanted) is not True
                    ):
                        raise _Denied

                observing = False

                def guard():
                    nonlocal budget, observing
                    check()
                    budget -= 1
                    if observer:
                        observing = True
                        observer("before_commit")
                        observing = False

                try:
                    check()
                    targets[name].sink.publish(wanted, previous, guard)
                except RecoveryStop:
                    raise
                except _Denied:
                    state = "blocked"
                except Exception:
                    if observing:
                        raise
                    state, _ = inspect(name)
                    if state == "pending":
                        state = "uncertain"
                else:
                    if observer:
                        observer("after_commit")
                    state, _ = inspect(name)
            states[name] = state
            if apply and state == "verified":
                verified.add(name)
                db.execute(
                    "UPDATE batches SET verified=? WHERE id=?",
                    (encode(sorted(verified)), batch.key),
                )
            db.commit()

        verified, receipt = begin()
        for name in plan:
            current, _ = inspect(name)
            if current != "pending":
                states[name] = current
            elif states[name] == "verified":
                states[name] = "drift"
        ok = all(state == "verified" for state in states.values())
        if apply:
            verified.update(n for n, s in states.items() if s == "verified")
            db.execute(
                "UPDATE batches SET verified=?,complete=? WHERE id=?",
                (encode(sorted(verified)), int(ok), batch.key),
            )
            db.commit()
        return Result(
            ok and (apply or receipt),
            states,
            manifest,
            check_source,
            outstanding() if check_source is not None else (),
        )
