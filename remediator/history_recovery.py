"""One-shot local file recovery after a confirmed late delivery."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

from remediator import casebook


@dataclass(frozen=True)
class Scope:
    job: str
    env: str
    target: str
    schema: str
    job_version: str
    stage: str
    producer: str
    policy_version: str


@dataclass(frozen=True)
class Incident:
    scope: Scope
    partition: str
    version: str
    error_code: str
    write_state: str
    failed_at: datetime
    deadline: datetime

    @property
    def input_ref(self):
        return f"{self.partition}:{self.version}"


@dataclass(frozen=True)
class Permit:
    incident: Incident
    approved: bool
    paused: bool
    stopped: bool
    safe_to_retry: bool
    retries_left: int
    due_at: datetime


@dataclass(frozen=True)
class Registration:
    incident: Incident
    source: Path
    output: Path
    transform: Callable[[bytes], bytes]
    verify: Callable[[bytes, bytes], bool]
    policy: Callable[[Incident], Permit | None]


@dataclass(frozen=True)
class Result:
    state: str
    reason: str
    evidence: tuple[str, ...] = ()


class _Hold(Exception):
    pass


def _require(condition, reason):
    if not condition:
        raise _Hold(reason)


def _utc(value):
    _require(isinstance(value, datetime) and value.utcoffset() is not None, "missing timezone")
    return value.astimezone(timezone.utc)


def _day(value):
    day = date.fromisoformat(value)
    _require(day.isoformat() == value, "invalid partition")
    return day


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _history(path, incident, now, size, action="wait_for_delivery"):
    # Use the casebook validators, retaining two additional scope fields.
    cases = {}
    for line in path.read_text(encoding="utf8").splitlines():
        if not line.strip():
            continue
        raw = json.loads(line, object_pairs_hook=casebook._unique_fields)
        if raw["type"] == "confirm":
            conf = casebook._confirm(raw)
            case = cases.get(conf["case_id"])
            casebook._match(case, conf)
            case["confirmation"] = conf
        else:
            _require(raw["type"] == "case", "invalid history")
            case = casebook._case(raw)
            _require(case["case_id"] not in cases, "duplicate case")
            cases[case["case_id"]] = dict(case, confirmation=None,
                                          producer=raw.get("producer"),
                                          policy_version=raw.get("policy_version"))

    scope = asdict(incident.scope)
    support = []
    days = set()
    for key, case in cases.items():
        if case["error_code"] != incident.error_code or any(case[k] != v for k, v in scope.items()):
            continue
        conf = case["confirmation"]
        _require(conf and conf["result"] == "resolved" and case["action"] == action
                 and case["write_state"] == "empty", "unconfirmed or conflicting history")
        _require(conf["confirmed_at"] <= _utc(incident.failed_at), "confirmation after incident")
        if (now - case["occurred_at"]).total_seconds() > casebook.DEFAULTS["max_age_days"] * 86400:
            continue
        day, version = case["input_ref"].split(":", 1)
        casebook._token(version, "version")
        _require(_day(day) < _day(incident.partition) and day not in days, "duplicate or later partition")
        days.add(day)
        scale = casebook.DEFAULTS["scale"]
        _require(case["input_size"] and 1 / scale <= size / case["input_size"] <= scale,
                 "input scale changed")
        support.append(key)
    _require(support, "no verified precedent")
    return tuple(sorted(support))


def _check(book, reg, clock):
    item = reg.incident
    marker = reg.source.with_name(reg.source.name + ".commit")
    raw = marker.read_bytes()
    signal = json.loads(raw, object_pairs_hook=casebook._unique_fields)
    digest = signal.pop("sha256")
    data = reg.source.read_bytes()
    _require(data and digest == _digest(data) and raw == marker.read_bytes(), "source changed")
    observed = _utc(clock())
    evidence = _history(book, item, observed, len(data))
    permit = reg.policy(item)
    _require(isinstance(permit, Permit) and permit.incident == item and permit.approved is True
             and permit.paused is False and permit.stopped is False and permit.safe_to_retry is True
             and type(permit.retries_left) is int and permit.retries_left > 0, "policy hold")
    now = _utc(clock())
    _require(now >= observed, "clock moved backwards")
    _require(_utc(item.failed_at) <= now < _utc(item.deadline) and _utc(permit.due_at) <= now,
             "outside retry window")
    reason = casebook._delivery_check(asdict(item.scope), now, item.input_ref,
                                      item.scope.producer, signal)
    _require(not reason, reason)
    _require(casebook._time(signal["observed_at"], "observed_at") >= item.failed_at,
             "observation predates failure")
    _require(reg.source.read_bytes() == data and marker.read_bytes() == raw, "source changed")
    _require(not os.path.lexists(reg.output), "possible prior write")
    return data, evidence


def recover(book: Path, journal: Path, incident: Incident, registration: Registration, *,
            enabled=False, clock=lambda: datetime.now(timezone.utc)) -> Result:
    """Retry one registered pure transform. Preserve the journal across restarts."""
    if enabled is not True:
        return Result("held", "disabled")
    if (incident != registration.incident or incident.error_code != "source_missing"
            or incident.write_state != "empty"):
        return Result("held", "unregistered or unsafe incident")
    reg = registration
    try:
        for field, value in asdict(incident.scope).items():
            casebook._token(value, field)
        _day(incident.partition)
        casebook._token(incident.version, "version")
        casebook._token(incident.input_ref, "input_ref")
        paths = [book, journal, reg.source, reg.source.with_name(reg.source.name + ".commit"), reg.output]
        _require(len(set(paths)) == len(paths) and all(p.resolve() == p for p in paths),
                 "expected distinct canonical absolute paths")
        snapshot = _check(book, reg, clock)
        with closing(sqlite3.connect(journal)) as db:
            return _execute(db, book, reg, clock, snapshot)
    except _Hold as exc:
        return Result("held", str(exc))
    except Exception as exc:
        return Result("held", f"cannot establish safety ({type(exc).__name__})")


def _execute(db, book, reg, clock, snapshot):
    item = reg.incident
    scope = item.scope
    stream = json.dumps([scope.env, scope.job, scope.target])
    key = json.dumps([stream, item.partition])
    data, evidence = snapshot
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS history_runs (
            work TEXT PRIMARY KEY, stream TEXT, input_ref TEXT, source_digest TEXT,
            output TEXT UNIQUE, evidence TEXT, state TEXT, reason TEXT, output_digest TEXT,
            incident TEXT)""")
        db.execute("BEGIN IMMEDIATE")
        _require(not db.execute("""SELECT 1 FROM history_runs WHERE work=? OR output=?
                     OR (stream=? AND state!='done')""", (key, str(reg.output), stream)).fetchone(),
                 "already claimed or unresolved stream")
        db.execute("INSERT INTO history_runs VALUES (?,?,?,?,?,?,'claimed','',NULL,?)",
                   (key, stream, item.input_ref, _digest(data), str(reg.output), json.dumps(evidence),
                    json.dumps(asdict(item), default=datetime.isoformat)))

    # A crash leaves a durable claim. Never infer success or retry from a timeout.
    checksum = None
    try:
        _require(_check(book, reg, clock) == snapshot, "changed before execution")
        result = reg.transform(data)
        _require(isinstance(result, bytes) and result and reg.verify(data, result) is True,
                 "invalid transform result")
        with tempfile.NamedTemporaryFile(dir=reg.output.parent) as stage:
            stage.write(result)
            stage.flush()
            os.fsync(stage.fileno())
            _require(_check(book, reg, clock) == snapshot, "changed before publication")
            os.link(stage.name, reg.output)
        published = reg.output.read_bytes()
        _require(published == result and reg.verify(data, published) is True, "publication unverified")
        checksum = _digest(published)
        outcome = Result("done", "verified local publication", evidence)
    except _Hold as exc:
        outcome = Result("held", str(exc), evidence)
    except Exception as exc:
        outcome = Result("held", f"inspect uncertain result ({type(exc).__name__})", evidence)
    with db:
        db.execute("UPDATE history_runs SET state=?, reason=?, output_digest=? WHERE work=?",
                   (outcome.state, outcome.reason, checksum, key))
    return outcome
