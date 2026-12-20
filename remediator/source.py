"""Independent producer commitments for final, full business-day replacements."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date
from hashlib import sha256

Rows = Iterable[tuple[str, str | int]]


def fingerprint(value):
    return sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


@dataclass(frozen=True)
class Scope:
    job: str
    day: str
    input_version: str
    revision: str
    generation: int

    def __post_init__(self):
        if date.fromisoformat(self.day).isoformat() != self.day:
            raise ValueError("invalid day")
        for name in (self.job, self.input_version, self.revision):
            if type(name) is not str or not name.strip() or "\0" in name:
                raise ValueError("invalid scope")
            name.encode()
        if type(self.generation) is not int or not 0 < self.generation < 2**63:
            raise ValueError("invalid generation")


@dataclass(frozen=True)
class Evidence:
    scope: Scope
    entries: tuple[tuple[str, str], ...]
    closed: bool
    complete: bool
    seal: str


def _entries(rows):
    for key, value in rows:
        if (
            type(key) is not str
            or not key.strip()
            or "\0" in key
            or type(value) not in (str, int)
        ):
            raise ValueError("invalid source row")
        key.encode()
        yield fingerprint(key), fingerprint(value)


def _seal(scope, entries, closed, complete):
    return fingerprint([asdict(scope), entries, closed, complete])


def capture(
    scope: Scope, producer_rows: Rows, *, closed: bool, complete: bool
) -> Evidence:
    """Run upstream on an independent consistent read before transport."""
    entries = tuple(sorted(_entries(producer_rows)))
    return Evidence(
        scope, entries, closed, complete, _seal(scope, entries, closed, complete)
    )


@dataclass(frozen=True)
class Check:
    scope: Scope
    reason: str
    missing: int | None = None
    sample: tuple[str, ...] = ()
    extra: int = 0
    changed: int = 0
    duplicates: int = 0

    @property
    def ok(self):
        return self.reason in ("matched", "empty")


def compare(
    scope: Scope, received: Rows, evidence: Evidence | None, *, observed=True
) -> Check:
    """Compare exact typed values. Sample at most five truncated key hashes."""
    if evidence is None:
        return Check(scope, "no_evidence")
    if evidence.scope != scope:
        other = evidence.scope
        if (scope.job, scope.day, scope.revision) != (
            other.job,
            other.day,
            other.revision,
        ):
            return Check(scope, "wrong_scope")
        return Check(
            scope,
            "stale_evidence"
            if other.generation < scope.generation
            else "wrong_version",
        )
    if evidence.closed is not True:
        return Check(scope, "open")
    if evidence.complete is not True:
        return Check(scope, "incomplete_evidence")
    expected = dict(evidence.entries)
    if len(expected) != len(evidence.entries) or evidence.seal != _seal(
        scope, evidence.entries, True, True
    ):
        return Check(scope, "invalid_evidence")
    if observed is not True:
        return Check(scope, "incomplete_read")
    return _compare_entries(scope, list(_entries(received)), expected)


def _compare_entries(scope, entries, expected):
    actual = dict(entries)
    duplicates = len(entries) - len(actual)
    missing = sorted(expected.keys() - actual.keys())
    extra = len(actual.keys() - expected.keys())
    changed = sum(expected[k] != v for k, v in entries if k in expected)
    if duplicates:
        reason = "duplicate"
    elif missing and extra:
        reason = "substitution"
    elif missing:
        reason = "partial_loss" if actual else "total_loss"
    elif extra:
        reason = "unexpected"
    elif changed:
        reason = "changed"
    else:
        reason = "matched" if actual else "empty"
    return Check(
        scope,
        reason,
        len(missing),
        tuple(k[:16] for k in missing[:5]),
        extra,
        changed,
        duplicates,
    )


# One high-water mark per replacement stream, separate from publication receipts.
SCHEMA = """CREATE TABLE source_checks(stream TEXT PRIMARY KEY, job TEXT,
             generation INTEGER, version TEXT, revision TEXT, seal TEXT, report TEXT, ok INTEGER)"""


def history(db, job=None):
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='source_checks'"
    ).fetchone():
        return ()
    checks = []
    for (payload,) in db.execute(
        "SELECT report FROM source_checks WHERE (? IS NULL OR job=?) ORDER BY stream",
        (job, job),
    ):
        item = json.loads(payload)
        item["scope"] = Scope(**item["scope"])
        item["sample"] = tuple(item["sample"])
        checks.append(Check(**item))
    return tuple(checks)


def record(db, stream, check, evidence, apply):
    """Within caller's writer transaction. Never roll back a later observation."""
    scope = check.scope
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='source_checks'"
    ).fetchone():
        if not apply:
            return check
        db.execute(SCHEMA)
    prior = db.execute(
        "SELECT generation,version,revision,seal,report FROM source_checks WHERE stream=?",
        (stream,),
    ).fetchone()
    seal = evidence.seal if check.missing is not None else None
    if prior:
        generation, version, revision, old, report = prior
        if generation > scope.generation:
            return Check(scope, "stale_delivery")
        if generation == scope.generation:
            if version != scope.input_version or revision != scope.revision:
                return Check(scope, "generation_conflict")
            if json.loads(report)["reason"] == "version_reused":
                return Check(scope, "version_reused")
            if old and seal and old != seal:
                check = Check(scope, "generation_conflict")
            seal = old or seal
        elif version == scope.input_version:
            check = Check(scope, "version_reused")
    if apply:
        db.execute(
            "INSERT OR REPLACE INTO source_checks VALUES(?,?,?,?,?,?,?,?)",
            (
                stream,
                scope.job,
                scope.generation,
                scope.input_version,
                scope.revision,
                seal,
                json.dumps(asdict(check)),
                int(check.ok),
            ),
        )
    return check


@dataclass(frozen=True)
class Audit:
    origin: Check
    transit: Check
    end_to_end: Check


def audit(
    scope: Scope,
    receipt: Evidence | None,
    producer: Evidence | None,
    received: Rows,
    *,
    observed=True,
) -> Audit:
    """Measure pre-storage and transport gaps separately without decoding proofs."""
    rows = tuple(received)
    transit = compare(scope, rows, producer, observed=observed)
    end = compare(scope, rows, receipt, observed=observed)
    if end.missing is None and end.reason != "incomplete_read":
        origin = Check(scope, end.reason)
    elif transit.missing is None and transit.reason != "incomplete_read":
        origin = Check(scope, "producer_" + transit.reason)
    else:
        origin = _compare_entries(scope, producer.entries, dict(receipt.entries))
    return Audit(origin, transit, end)
