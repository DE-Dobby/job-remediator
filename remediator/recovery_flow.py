"""Reconcile reviewed, immutable local generations in dependency order."""
from __future__ import annotations

import json
import math
import os
import sqlite3
from contextlib import ExitStack, closing
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

from remediator import casebook, dependency_recovery as dr, failure_trace
from remediator import gap_recovery, history_recovery as history, reprocessing_plan

Key = dr.Key
Inputs = dict[Key, bytes]


@dataclass(frozen=True)
class Work:
    key: Key
    file: dr.File
    close: datetime
    requires: tuple[Key, ...] = ()
    route: str = "input"  # input, backfill, derive, retry, history
    transform: Callable[[Inputs], bytes] | None = None
    verify: Callable[[Inputs, bytes], bool] | None = None
    retry: dr.Retry | None = None
    incident: history.Incident | None = None


@dataclass(frozen=True)
class Check:
    """Authoritative inventory plus a live, generation-specific dispatch permit."""
    key: Key
    version: str
    publication: str  # absent, committed, empty, uncertain
    digest: str = ""
    owner: str = ""  # never_started, blocked, local_failure, ledger
    authorized: bool = False
    writer_closed: bool = False
    paused: bool = True
    stopped: bool = True
    remaining: int = 0
    due: datetime | None = None
    deadline: datetime | None = None
    attempt: int | None = None
    signal: dict | None = None
    input_size: int = 0
    incident: history.Incident | None = None


def impact(spec, source, changed, hours=None):
    """Return exact input keys for a corrected daily source, optionally built from hours."""
    changed = tuple(changed)
    if not changed:
        raise ValueError("expected changed partitions")
    days = sorted({part[:10] for part in changed})
    plan = reprocessing_plan.plan(spec, source, days, "corrected")
    if plan["status"] == "unknown":
        raise ValueError(plan["reason"])
    edges = {}
    if hours is None and any(len(p) != 10 for p in changed):
        raise ValueError("hourly corrections require the full calendar")
    if hours is not None:
        if spec["day_start"] != "00:00":
            raise ValueError("hourly rollups require calendar days")
        zone = ZoneInfo(spec["timezone"])
        for day in days:
            parts = tuple(hours[day])
            if (not parts or len(set(parts)) != len(parts)
                    or any(len(p) != 22 or p[:10] != day for p in parts)
                    or not {p for p in changed if p[:10] == day} <= set(parts)):
                raise ValueError("incomplete hourly schedule")
            for part in parts:
                hour = datetime.fromisoformat(part)
                if (hour.utcoffset() is None or hour.minute
                        or hour.astimezone(zone).isoformat(timespec="minutes") != part):
                    raise ValueError("expected a local hour with offset")
            edges[source, day] = tuple((source, p) for p in parts)
    for step in plan["steps"]:
        edges[step["job"], step["partition"]] = tuple(
            (r["job"], r["partition"]) for r in step["requires"])
    return edges


class Hold(Exception):
    pass


def _need(ok, reason):
    if not ok:
        raise Hold(reason)


def _stamp(at):
    if not isinstance(at, datetime) or at.utcoffset() is None:
        raise ValueError("expected aware time")
    return at.timestamp()


def _ref(w):
    return dict(job=w.key[0], partition=w.key[1], version=w.file.version)


def _precedent(w, check, event, inputs, book, now):
    item = w.incident
    _need(check.incident == item, "current incident or contract changed")
    for value in asdict(item.scope).values():
        casebook._token(value, "scope")
    casebook._token(item.version, "version")
    _need((item.scope.job, item.partition, item.version) == (*w.key, w.file.version)
          and item.write_state == "empty" and item.error_code == event["code"]
          and int(_stamp(item.failed_at)) == event["at"]
          and _stamp(item.failed_at) <= now.timestamp() < _stamp(item.deadline),
          "incident mismatch or expired")
    if item.error_code == "source_missing":
        _need(len(inputs) == 1 and (item.scope.producer, item.partition) in inputs,
              "wrong delivery")
        data = next(iter(inputs.values()))
        signal = dict(check.signal or {})
        _need(signal.pop("sha256", None) == dr._digest(data), "delivery digest")
        reason = casebook._delivery_check(asdict(item.scope), now, item.input_ref,
                                         item.scope.producer, signal)
        _need(not reason, reason)
        _need(casebook._time(signal["observed_at"], "observed_at") >= item.failed_at,
              "old delivery")
        action, size = "wait_for_delivery", len(data)
    else:
        _need(item.error_code == "http_rate_limited" and not inputs
              and type(check.input_size) is int and check.input_size > 0
              and _stamp(check.due) > _stamp(item.failed_at), "missing 429 retry window")
        action, size = "wait_for_service", check.input_size
    return history._history(book, item, now, size, action)


def _claim(path, w, evidence):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS recovery_flow(
            work TEXT PRIMARY KEY, output TEXT UNIQUE, cases TEXT, digest TEXT)""")
        try:
            db.execute("INSERT INTO recovery_flow VALUES (?,?,?,NULL)",
                       (json.dumps([*w.key, w.file.version]), str(w.file.path), json.dumps(evidence)))
        except sqlite3.IntegrityError:
            raise Hold("already claimed, inspect prior execution") from None


def _previous(path, w):
    if not os.path.lexists(path):
        return None
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='recovery_flow'").fetchone():
            return None
        rows = db.execute("SELECT work, output, digest, cases FROM recovery_flow WHERE work=? OR output=?",
                          (json.dumps([*w.key, w.file.version]), str(w.file.path))).fetchall()
        if not rows:
            return None
        _need(len(rows) == 1 and rows[0][:2] == (json.dumps([*w.key, w.file.version]),
                                               str(w.file.path)) and rows[0][2],
              "unresolved or conflicting claim")
        return rows[0][2], tuple(json.loads(rows[0][3]))


@dataclass(frozen=True)
class Correction:
    spec: dict
    source: str
    changed: tuple[str, ...]
    hours: dict[str, tuple[str, ...]] | None = None


def _select(jobs, correction):
    edges = impact(correction.spec, correction.source, correction.changed, correction.hours)
    selected = {}
    pending = [(correction.source, p) for p in correction.changed] + list(edges)
    while pending:
        key = pending.pop()
        if key in selected:
            continue
        if key not in jobs:
            raise ValueError(f"missing registration for {key}")
        w = jobs[key]
        if key in edges:
            if w.requires and w.requires != edges[key]:
                raise ValueError("registration disagrees with impact")
            w = replace(w, requires=edges[key])
        selected[key] = w
        pending.extend(w.requires)
    return selected


def recover(schedule: list[Work], observations: list[dict], probe: Callable[[Work], Check],
            *, journal: Path, book: Path | None = None, execute=False, use_history=True,
            limit=1, grace=timedelta(), correction: Correction | None = None,
            clock=lambda: datetime.now(timezone.utc)):
    """One snapshot, one owner per work item. Only execute=True may take claims."""
    if (type(execute) is not bool or type(use_history) is not bool or type(limit) is not int
            or limit < 0 or grace < timedelta()):
        raise ValueError("invalid options")
    start = _stamp(clock())
    jobs = {w.key: w for w in schedule}
    if len(jobs) != len(schedule):
        raise ValueError("duplicate work")
    if correction:
        jobs = _select(jobs, correction)
        schedule = list(jobs.values())
    paths = [journal] + ([book] if book else [])
    decisions = set()
    steps = []
    for w in schedule:
        close = _stamp(w.close)
        part = w.key[1]
        if len(part) == 22 and close < _stamp(datetime.fromisoformat(part)) + 3600:
            raise ValueError("hour closes before its end")
        if len(part) == 13:
            raise ValueError("use an explicit offset for hourly work")
        if w.route == "derive" and len(part) == 10 and any(
                len(k[1]) == 22 and k[1][:10] != part for k in w.requires):
            raise ValueError("hour belongs to another date")
        paths.extend((w.file.path, w.file.marker))
        if (w.route not in ("input", "backfill", "derive", "retry", "history")
                or not math.isfinite(w.file.since) or w.file.since <= 0
                or bool(w.incident) != (w.route == "history")
                or (w.route == "retry" and not w.retry)
                or (w.route == "derive" and not w.requires)
                or (w.retry and w.route not in ("retry", "history"))):
            raise ValueError("invalid registration")
        if w.retry:
            r = w.retry
            if (r.run.job != w.key[0] or r.requires != w.requires or r.decision_id in decisions
                    or not math.isfinite(r.deadline) or w.transform is not None):
                raise ValueError("retry mismatch")
            decisions.add(r.decision_id)
        steps.append(dict(**_ref(w), requires=[_ref(jobs[k]) for k in w.requires]))
    if (len(paths) != len(set(paths))
            or any(p.resolve() != p for p in paths)):
        raise ValueError("duplicate work or non-distinct canonical paths")
    observations = list(observations)
    trace = failure_trace.trace(steps, observations, version="default", as_of=int(start))
    if trace["status"] == "unknown":
        raise ValueError(trace["reason"])
    current, seen = failure_trace._snapshot(observations, int(start))
    stops = {failure_trace._key(s["work"]): s["reason"] for s in trace["stops"]}
    graph = TopologicalSorter({w.key: w.requires for w in sorted(
        schedule, key=lambda x: (_stamp(x.close), x.key))})
    results, verified = {}, {}
    last = start

    def now():
        nonlocal last
        stamp = _stamp(clock())
        _need(stamp >= last, "clock moved backwards")
        last = stamp
        return stamp

    def inventory(w):
        f = w.file
        check = deepcopy(probe(w))
        _need(isinstance(check, Check) and (check.key, check.version) == (w.key, f.version)
              and f.path.resolve() == f.path and f.marker.resolve() == f.marker
              and now() >= f.since, "generation changed or not due")
        return check

    def read(w):
        check = inventory(w)
        _need(check.publication == "committed", "unconfirmed publication")
        data, why = dr._read(w.key, w.file, clock=now)
        _need(data and check.digest == dr._digest(data), why or "digest mismatch")
        return data

    def inspect(w, event):
        check = inventory(w)
        _need(check.publication == "absent" and not os.path.lexists(w.file.path)
              and not os.path.lexists(w.file.marker), "possible prior write")
        _need(check.authorized is True and check.writer_closed is True
              and check.paused is False and check.stopped is False
              and type(check.remaining) is int and check.remaining > 0, "policy hold")
        _need(not any(k[:2] == w.key and k[2] != w.file.version
                      and current.get(k, {}).get("state") != "success" for k in seen),
              "unresolved other generation")
        if w.retry or w.route == "history":
            owner = "ledger" if w.retry else "local_failure"
            _need(check.owner == owner and event and event["state"] == "failed"
                  and type(check.attempt) is int and event["attempt"] == check.attempt,
                  "wrong failure or retry owner")
            if w.retry:
                _need(w.retry.run.attempt == check.attempt and now() < w.retry.deadline,
                      "stale retry")
                # dispatch.check may persist a governor trip, even before a claim.
                _need(execute, "live ledger checks required at execution")
                with closing(dr.ledger.connect()) as conn:
                    row = dr.dispatch.decision(conn, w.retry.decision_id)
                    _need(row and row["error_code"] == event["code"] and row["due"]
                          and not row["rerun_refused"] and row["rerun_safe"] == "yes",
                          "decision mismatch or delay")
                    ids = dr.ledger.Ids(row["job_id"], row["job_run_id"])
                    _need(dr.ledger.asis_retries(conn, ids, w.retry.run) < dr.config.MAX_ASIS_RETRIES,
                          "retry limit")
                why = gap_recovery._policy(w.retry)
                _need(not why, why)
        else:
            _need((check.owner == "never_started" and event is None)
                  or (w.route == "derive" and check.owner == "blocked" and event
                      and event["state"] == "upstream_failed" and check.attempt == event["attempt"]),
                  "not independently authorized unstarted work")
        _need(check.due is not None and check.deadline is not None, "missing dispatch window")
        inputs = {}
        for k in w.requires:
            _need(k in verified, "unverified input")
            inputs[k] = read(jobs[k])
            _need(dr._digest(inputs[k]) == verified[k], "input changed")
        evidence = ()
        if w.incident:
            _need(use_history and book, "history disabled or missing")
            if inputs:
                _need(all(jobs[k].file.version == w.incident.version for k in inputs),
                      "different delivery version")
            evidence = _precedent(w, check, event, inputs, book,
                                   datetime.fromtimestamp(now(), timezone.utc))
        _need(inventory(w) == check, "permit changed")
        stamp = now()
        _need(_stamp(check.due) <= stamp < _stamp(check.deadline)
              and (not w.retry or stamp < w.retry.deadline)
              and (not w.incident or stamp < _stamp(w.incident.deadline)), "outside dispatch window")
        _need(w.verify and (w.retry or w.transform), "missing reviewed operation")
        return check, inputs, evidence

    def run(w, row):
        nonlocal limit
        key = (*w.key, w.file.version)
        _need(start >= _stamp(w.close) + grace.total_seconds(), "not closed")
        check = inventory(w)
        if key in seen and key not in current:
            raise Hold("conflicting attempts")
        previous = _previous(journal, w)
        if previous:
            _need(check.publication == "committed" and previous[0] == check.digest,
                  "previous publication changed")
            row["cases"] = previous[1]
        if check.publication == "committed":
            data = read(w)
            if w.route != "input" or w.requires:
                inputs = {k: read(jobs[k]) for k in w.requires}
                _need(all(verified.get(k) == dr._digest(v) for k, v in inputs.items())
                      and w.verify and w.verify(inputs, data) is True,
                      "unverified existing generation")
            verified[w.key] = row["digest"] = dr._digest(data)
            row["state"] = "complete"
            return
        if check.publication == "empty":
            _need(key not in seen or current[key]["state"] == "success", "contradictory empty receipt")
            _need(check.writer_closed is True and not os.path.lexists(w.file.path)
                  and not os.path.lexists(w.file.marker), "conflicting empty receipt")
            row["state"] = "empty"
            return
        _need(check.publication == "absent" and not os.path.lexists(w.file.path)
              and not os.path.lexists(w.file.marker), "publication uncertain")
        row["gap"] = True
        _need(w.route != "input", "no recovery registration")
        # A freshly verified delivery can resolve a missing source after the failure.
        delivery = (w.incident and w.incident.error_code == "source_missing"
                    and stops.get(key) in ("newer_input_observation", "unresolved_input")
                    and current.get(key, {}).get("kind") == "local")
        _need(key not in seen or key not in stops or delivery, stops.get(key))
        snapshot = inspect(w, current.get(key))
        check, inputs, evidence = snapshot
        row["cases"] = evidence
        if not execute:
            row["state"] = "planned"
            return
        _need(limit > 0, "limit")
        limit -= 1
        claim = None
        with ExitStack() as stack:
            if w.retry:
                claim, issue = dr._authorize(w.retry, w.file, stack)
                _need(claim, issue.reason if issue else "claim denied")
            try:
                _claim(journal, w, evidence)

                def recheck():
                    _need(inspect(w, current.get(key)) == snapshot, "evidence changed")

                recheck()
                transform = w.retry.transform if w.retry else w.transform
                data = transform(dict(inputs))
                _need(isinstance(data, bytes) and data and w.verify(dict(inputs), data) is True,
                      "invalid result")
                recheck()
                dr.publish(w.key, w.file, data, clock=now)
                actual = read(w)
                _need(actual == data and w.verify(dict(inputs), actual) is True,
                      "publication verification failed")
                digest = dr._digest(actual)
                with closing(sqlite3.connect(journal)) as db, db:
                    db.execute("UPDATE recovery_flow SET digest=? WHERE output=?",
                               (digest, str(w.file.path)))
                verified[w.key] = row["digest"] = digest
                row["state"] = "done"
            finally:
                if claim:
                    dr.rerun_guard.finish(claim, "done" if w.key in verified else "refused",
                                          "recovery flow " + row["state"])

    for key in graph.static_order():
        w = jobs[key]
        row = results[key] = dict(**_ref(w), route=w.route, state="held", gap=False, cases=())
        try:
            run(w, row)
        except (Hold, history._Hold) as exc:
            row["reason"] = str(exc)
        except Exception as exc:
            row["reason"] = type(exc).__name__
    return dict(trace=trace, work=list(results.values()))


def main():
    """Inspect a data-only inventory export. Never import operations from a manifest."""
    import argparse

    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    data = reprocessing_plan.load_spec(args.manifest)
    at = datetime.fromisoformat(data["as_of"])
    schedule, inventory = [], {}
    for entry in data["schedule"]:
        key = entry["job"], entry["partition"]
        file = dr.File(Path(entry["path"]), entry["version"], entry["since"])
        schedule.append(Work(key, file, datetime.fromisoformat(entry["close"]),
                             tuple(tuple(k) for k in entry.get("requires", []))))
        inventory[key] = Check(key, file.version, entry["publication"], entry.get("digest", ""),
                               writer_closed=entry.get("writer_closed", False))
    result = recover(schedule, data["observations"], lambda w: inventory[w.key],
                     journal=Path(data["journal"]), clock=lambda: at)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
