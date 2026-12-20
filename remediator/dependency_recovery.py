"""Opt-in, single-host recovery of registered batch file transforms."""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import sqlite3
import time
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Callable

from remediator import config, core, dispatch, ledger, notify, rerun_guard

Key = tuple[str, str]


@dataclass(frozen=True)
class File:
    path: Path
    version: str
    since: float  # earliest acceptable producer commit (epoch seconds)

    @property
    def marker(self):
        return self.path.with_name(self.path.name + ".commit")


@dataclass(frozen=True)
class Retry:
    run: core.RunIdentity
    decision_id: int
    requires: tuple[Key, ...]
    deadline: float
    transform: Callable[[dict[Key, bytes]], bytes]
    action: str | None = None
    causes: tuple[Key, ...] = ()


@dataclass(frozen=True)
class Result:
    state: str
    reason: str = ""


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _exclusive(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def publish(key: Key, file: File, data: bytes | None, *, clock=time.time):
    """Producer protocol. None records definitive failure. Never replace a generation."""
    if data is not None:
        if not data or not isinstance(data, bytes):
            raise ValueError("expected nonempty bytes")
        _exclusive(file.path, data)
    record = [*key, file.version, clock(), _digest(data) if data is not None else None]
    _exclusive(file.marker, json.dumps(record).encode())


def _read(key, file, *, clock=time.time):
    try:
        marker = file.marker.read_bytes()
        record = json.loads(marker)
        if type(record) is not list:
            return None, "invalid marker"
        job, partition, version, stamp, digest = record
        if (job, partition, version) != (*key, file.version):
            return None, "wrong job, partition or version"
        if type(stamp) not in (int, float) or not file.since <= stamp <= clock():
            return None, "stale or future commit"
        if digest is None:
            return None, "producer failed"
        data = file.path.read_bytes()
        if data and digest == _digest(data) and marker == file.marker.read_bytes():
            return data, ""
        return None, "partial or conflicting data"
    except (ValueError, TypeError, OSError):
        return None, "missing or invalid commit/data"


def _authorize(retry, file, stack):
    """Narrow the set of eligible decisions before the standard dispatch check."""
    run, did = retry.run, retry.decision_id
    with closing(ledger.connect()) as conn:
        row = dispatch.decision(conn, did)
        if (run.job_type != "airflow_task" or not row or row["action"] not in ("retry", "retry_after")
                or row["mode"] not in ("shadow", "suggest", "auto")
                or row["rerun_refused"] or row["rerun_safe"] != "yes"
                or row["error_code"] in ("connection_lost", "commit_state_unknown")
                or (row["previous_writes"] or {}).get("state") in ("started", "finished")
                or row["rerun_evidence"] in ("write_stage_started", "commit_started",
                                              "command_ran", "side_effect_stage", "output_recorded")):
            return None, Result("held", "no safe automatic retry decision")
        outputs = row["output_snapshot"] or []
        if len(outputs) != 1 or outputs[0].get("commit_check") is not None:
            return None, Result("held", "expected one local output without a commit hook")
        if any(outputs[0].get(k) != v for k, v in {
            "kind": "path", "identifier": str(file.path), "external_writes": "none",
            "rerun_safe": "yes", "write_mode": "overwrite_partition",
        }.items()):
            return None, Result("held", "unreviewed output or external effects")
        if row["action"] == "retry_after":
            stored = ledger.get_decision(conn, row["failure_id"])
            if not stored or stored["decision_id"] != did or not stored["delay_s"]:
                return None, Result("held", "unknown delay")
        if not row["due"]:
            return None, Result("waiting", "retry delay")
        ids = ledger.Ids(row["job_id"], row["job_run_id"])
        if ledger.asis_retries(conn, ids, run) >= config.MAX_ASIS_RETRIES:
            return None, Result("held", "retry budget exhausted")
    claim, reason = rerun_guard.claim(run, did, rerun_guard.SIDE_JUDGE, stack=stack)
    return claim, Result("held", reason or "claim unavailable")


def _alert(key, retry, reason):
    run = retry.run
    event = notify.Event("held", f"dependency:{retry.decision_id}", "Dependency recovery held",
                         job=key[0], dag=run.workflow_id, task=run.task_id, run=run.run_key,
                         attempt=run.attempt,
                         why=f"{key[1]} {reason}", next_step="Inspect producer commits and retry claim.")
    try:
        with closing(ledger.connect()) as conn:
            notify.notify(event, conn)
    except Exception:
        notify.notify(event, only=("log",))


def _validate(steps, jobs, files):
    order = []
    paths = set()
    for key, file in files.items():
        job, part = key
        day = date.fromisoformat(part + "-01" if len(part) == 7 else part)
        if (not job or part not in (day.isoformat(), day.isoformat()[:7])
                or not isinstance(file.version, str) or not file.version.strip()
                or not math.isfinite(file.since) or file.since <= 0):
            raise ValueError("invalid generation")
        for path in (file.path, file.marker):
            if path != path.resolve() or path in paths:
                raise ValueError("requires distinct absolute immutable paths")
            paths.add(path)
    for step in steps:
        key = step["job"], step["partition"]
        if key not in jobs:
            raise ValueError("unregistered step")
        retry = jobs[key]
        required = [(r["job"], r["partition"]) for r in step["requires"]]
        if retry.action is not None or retry.causes or "action" in step or "causes" in step:
            causes = tuple((r["job"], r["partition"]) for r in step.get("causes", []))
            if ("causes" not in step or step.get("action") != retry.action
                    or causes != retry.causes or len(set(causes)) != len(causes)
                    or not set(causes).issubset(required)
                    or retry.action != ("recompute" if required else "recollect")
                    or bool(required) != bool(causes)):
                raise ValueError("unreviewed action or causes")
        if (key in order or key not in files or retry.run.job != key[0]
                or not math.isfinite(retry.deadline)
                or type(retry.decision_id) is not int or retry.decision_id <= 0
                or len(set(retry.requires)) != len(retry.requires)
                or len(set(required)) != len(required) or set(required) != set(retry.requires)
                or any(k not in files or (k in jobs and k not in order) for k in required)):
            raise ValueError("plan does not match registered DAG")
        order.append(key)
    if set(order) != set(jobs) or len({r.decision_id for r in jobs.values()}) != len(jobs):
        raise ValueError("missing or duplicate registration")
    return order


def _inputs(key, jobs, files, results, verified):
    snapshots = {}
    missing = []
    pending = list(jobs[key].requires)
    while pending:
        dep = pending.pop()
        if dep in snapshots:
            continue
        data, reason = _read(dep, files[dep])
        label = f"{dep[0]} {dep[1]} {files[dep].version}"
        if dep in jobs:
            previous = results[dep]
            if previous.state == "held":
                return None, Result("held", f"{label} held: {previous.reason}")
            if previous.state != "done":
                missing.append(label + " pending")
                continue
            pending.extend(jobs[dep].requires)
        if data and dep in verified and verified[dep] != _digest(data):
            return None, Result("held", f"{label} changed within tick")
        if reason == "producer failed":
            return None, Result("held", f"{label} {reason}")
        if reason:
            missing.append(f"{label} {reason}")
        snapshots[dep] = data
    if missing:
        return None, Result("waiting", ", ".join(missing))
    return snapshots, None


def _proof(data, snapshots):
    return _digest(json.dumps([_digest(data), [(k, _digest(v)) for k, v in
                                              sorted(snapshots.items())]]).encode())


def _advance(db, key, jobs, files, results, verified):
    retry, output = jobs[key], files[key]
    did = retry.decision_id
    contract = [key, asdict(retry.run), [(k, asdict(files[k])) for k in (key, *retry.requires)]]
    if retry.action:
        contract.extend([retry.action, retry.causes])
    identity = json.dumps(contract, default=str)
    with db:
        db.execute("INSERT OR IGNORE INTO recovery VALUES (?,?,?,'waiting','',NULL)",
                   (did, identity, retry.deadline))
        db.execute("UPDATE recovery SET deadline=min(deadline,?) WHERE id=?",
                   (retry.deadline, did))
    saved, deadline, state, reason, digest = db.execute(
        "SELECT identity,deadline,state,reason,digest FROM recovery WHERE id=?", (did,)).fetchone()

    def save(result, expected="waiting", checksum=None):
        with db:
            changed = db.execute("""UPDATE recovery SET state=?,reason=?,digest=?
                WHERE id=? AND state=?""", (result.state, result.reason, checksum, did, expected))
        if not changed.rowcount:
            raise RuntimeError("journal changed under lock")
        if result.state == "held":
            _alert(key, retry, result.reason)
        return result

    if state == "held":
        return Result(state, reason)
    if saved != identity:
        return save(Result("held", "registration changed"), state)
    if state == "claimed":
        return save(Result("held", "interrupted claim, inspect output"), state)
    snapshots, issue = _inputs(key, jobs, files, results, verified)
    if state == "done":
        data, reason = _read(key, output)
        if issue and issue.state == "waiting" and time.time() < deadline:
            return issue
        if data and not issue and _proof(data, snapshots) == digest:
            verified[key] = _digest(data)
            verified.update({k: _digest(v) for k, v in snapshots.items()})
            return Result("done")
        return save(Result("held", reason or (issue.reason if issue else "lineage changed")), state)
    if time.time() >= deadline:
        return save(Result("held", "deadline exceeded: " + (issue.reason if issue else "retry pending")))
    if os.path.lexists(output.path) or os.path.lexists(output.marker):
        return save(Result("held", f"possible prior output {key[0]} {output.version}"))
    if issue:
        return save(issue)
    save(Result("claimed"))
    claim = None
    try:
        with ExitStack() as stack:
            claim, issue = _authorize(retry, output, stack)
            if not claim:
                return save(issue, "claimed")
            current, issue = _inputs(key, jobs, files, results, verified)
            if time.time() >= deadline:
                return save(Result("held", "deadline exceeded during dispatch"), "claimed")
            if (issue or current != snapshots
                    or os.path.lexists(output.path) or os.path.lexists(output.marker)):
                return save(Result("held", issue.reason if issue else "input or output changed"), "claimed")
            data = retry.transform({k: current[k] for k in retry.requires})
            if time.time() >= deadline:
                return save(Result("held", "deadline exceeded before publish"), "claimed")
            publish(key, output, data)
            if _read(key, output)[0] != data:
                return save(Result("held", "output verification failed"), "claimed")
            result = save(Result("done"), "claimed", _proof(data, current))
            verified[key] = _digest(data)
            verified.update({k: _digest(v) for k, v in current.items()})
        rerun_guard.finish(claim, "done", "verified local partition")
        claim = None
        return result
    except Exception as exc:
        return save(Result("held", f"dispatch or output uncertain ({type(exc).__name__})"), "claimed")
    finally:
        if claim:
            rerun_guard.finish(claim, "refused", "local result uncertain, inspect before retry")


def tick(journal: Path, steps: list[dict], jobs: dict[Key, Retry],
         files: dict[Key, File]) -> dict[Key, Result]:
    """Run one bounded pass. Use the same durable SQLite file across workers."""
    order = _validate(steps, jobs, files)
    results, verified = {}, {}
    with closing(sqlite3.connect(journal)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS recovery (
            id INTEGER PRIMARY KEY, identity TEXT, deadline REAL, state TEXT, reason TEXT, digest TEXT)""")
        for key in order:
            lock = journal.with_name(f"{journal.name}.{jobs[key].decision_id}.lock")
            with lock.open("a") as stream:
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    results[key] = Result("waiting", "concurrent tick")
                    continue
                results[key] = _advance(db, key, jobs, files, results, verified)
    return results
