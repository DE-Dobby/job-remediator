"""Reconcile a closed business calendar against immutable local publications."""
from __future__ import annotations

import math
import re
import time
from contextlib import ExitStack, closing
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import Callable
from zoneinfo import ZoneInfo

from remediator import dependency_recovery as dr, reprocessing_plan


@dataclass(frozen=True)
class Slot:
    key: dr.Key
    close: datetime
    output: dr.File
    source: dr.Key
    version: str
    retained: dr.File | None = None
    retry: dr.Retry | None = None

    @property
    def action(self):
        return "recompute" if self.retained else "recollect"


@dataclass(frozen=True)
class Receipt:
    """Authoritative source and publication inventory, including negative evidence."""
    key: dr.Key
    version: str
    supply: str  # ready, empty, pending
    publication: str  # absent (terminal), committed, staging, duplicate, uncertain
    source_sha256: str = ""
    output_sha256: str = ""
    source: dr.Key | None = None


@dataclass(frozen=True)
class Finding:
    key: dr.Key
    version: str
    action: str
    state: str
    reason: str = ""
    digest: str = ""


def _validate(slots, zone):
    seen, paths, decisions = set(), set(), set()
    for slot in slots:
        job, part = slot.key
        day = date.fromisoformat(part[:10])
        earliest = datetime.combine(day, datetime.min.time(), zone).timestamp()
        if part != day.isoformat():
            hour = datetime.fromisoformat(part)
            if (hour.tzinfo is None or hour.minute or hour.second or hour.microsecond
                    or hour.astimezone(zone).isoformat(timespec="minutes") != part):
                raise ValueError("expected local ISO hour with offset")
            earliest = hour.timestamp() + 3600
        if (not job or slot.key in seen or slot.close.utcoffset() is None
                or slot.close.timestamp() < earliest
                or not slot.version.strip() or slot.output.version != slot.version
                or not slot.source[0] or slot.source[1] != part or slot.source == slot.key):
            raise ValueError("invalid or duplicate slot")
        seen.add(slot.key)
        for file in (slot.output, slot.retained):
            if file is None:
                continue
            if file.version != slot.version or not math.isfinite(file.since) or file.since <= 0:
                raise ValueError("invalid generation")
            for path in (file.path, file.marker):
                if path != path.resolve() or path in paths:
                    raise ValueError("expected distinct canonical paths")
                paths.add(path)
        retry = slot.retry
        if retry:
            deps = (slot.source,) if slot.retained else ()
            if (retry.run.job != job or type(retry.decision_id) is not int
                    or retry.decision_id <= 0 or retry.decision_id in decisions
                    or not math.isfinite(retry.deadline) or retry.requires != deps
                    or retry.causes != deps or retry.action != slot.action):
                raise ValueError("retry does not match slot")
            decisions.add(retry.decision_id)


def _exists(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _inspect(slot, probe):
    record = probe(slot.key)
    if (record.key, record.version, record.source) != (slot.key, slot.version, slot.source):
        return "changed", None, None
    output = slot.output
    for file in (output, slot.retained):
        if file and (file.path.resolve() != file.path or file.marker.resolve() != file.marker):
            return "uncertain", None, None
    if record.publication not in ("absent", "committed"):
        return (record.publication if record.publication in ("staging", "duplicate")
                else "uncertain"), None, None
    if record.publication == "committed":
        data, reason = dr._read(slot.key, output)
        if reason or not data:
            return "uncertain", None, None
        if record.supply != "ready" or dr._digest(data) != record.output_sha256:
            return "conflict", None, None
        return "complete", record, None
    if _exists(output.path) or _exists(output.marker):
        return "uncertain", None, None
    if time.time() < output.since:
        return "waiting", None, None
    if record.supply in ("empty", "pending"):
        return record.supply, None, None
    if record.supply != "ready" or not all(
            re.fullmatch("[0-9a-f]{64}", value)
            for value in (record.source_sha256, record.output_sha256)):
        return "unknown", None, None
    inputs = {}
    if slot.retained:
        data, reason = dr._read(slot.source, slot.retained)
        if reason or not data or dr._digest(data) != record.source_sha256:
            return "changed", None, None
        inputs[slot.source] = data
    elif record.source_sha256 != record.output_sha256:
        return "conflict", None, None
    return "gap", record, inputs


def _policy(retry):
    with closing(dr.ledger.connect()) as conn:
        row = dr.dispatch.decision(conn, retry.decision_id)
        if not row or row["mode"] != "auto" or row["action"] not in ("retry", "retry_after"):
            return "automatic retry not enabled"
        ok, detail = dr.dispatch.check(conn, retry.run, retry.decision_id,
                                       dr.rerun_guard.SIDE_JUDGE, None)
        return "" if ok else detail or "dispatch denied"


def _recover(slot, snapshot, probe, result):
    retry = slot.retry
    claim = None
    try:
        with ExitStack() as stack:
            reason = _policy(retry)
            if reason or time.time() >= retry.deadline:
                return replace(result, state="held", reason=reason or "expired")
            claim, issue = dr._authorize(retry, slot.output, stack)
            if not claim:
                return replace(result, state=issue.state, reason=issue.reason)
            if _inspect(slot, probe) != snapshot or time.time() >= retry.deadline:
                return replace(result, state="held", reason="evidence changed")
            _, record, inputs = snapshot
            data = retry.transform(dict(inputs))
            if not isinstance(data, bytes) or not data or dr._digest(data) != record.output_sha256:
                return replace(result, state="held", reason="unexpected transform result")
            reason = _policy(retry)
            if reason or _inspect(slot, probe) != snapshot or time.time() >= retry.deadline:
                return replace(result, state="held", reason=reason or "changed or expired")
            dr.publish(slot.key, slot.output, data)
            if dr._read(slot.key, slot.output)[0] != data:
                return replace(result, state="held", reason="publication verification failed")
            if probe(slot.key) != replace(record, publication="committed"):
                return replace(result, state="held", reason="inventory did not confirm commit")
        dr.rerun_guard.finish(claim, "done", "verified gap publication")
        claim = None
        return replace(result, state="done", digest=record.output_sha256)
    except Exception as exc:
        return replace(result, state="held", reason=type(exc).__name__)
    finally:
        if claim:
            dr.rerun_guard.finish(claim, "refused", "inspect gap and claim before retry")


def reconcile(slots: list[Slot], probe: Callable[[dr.Key], Receipt], *,
              start: date, end: date, timezone: str, now: datetime,
              grace: timedelta, limit: int, execute: bool = False) -> list[Finding]:
    """Scan an explicit schedule in close order. Unlisted periods are unscheduled."""
    if (start > end or now.utcoffset() is None or grace < timedelta()
            or type(limit) is not int or limit < 0 or type(execute) is not bool):
        raise ValueError("invalid recovery window")
    slots = sorted(slots, key=lambda s: (s.close.timestamp(), s.key))
    _validate(slots, ZoneInfo(timezone))
    results = []
    for slot in slots:
        if not start <= date.fromisoformat(slot.key[1][:10]) <= end:
            continue
        result = Finding(slot.key, slot.version, slot.action, "waiting")
        if now.timestamp() >= slot.close.timestamp() + grace.total_seconds():
            try:
                snapshot = _inspect(slot, probe)
            except Exception as exc:
                result = replace(result, state="unknown", reason=type(exc).__name__)
            else:
                state, record, _ = snapshot
                result = replace(result, state=state,
                                 digest=record.output_sha256 if state == "complete" else "")
                if state == "gap" and execute:
                    if not slot.retry:
                        result = replace(result, state="held", reason="unregistered")
                    elif limit == 0:
                        result = replace(result, state="deferred", reason="limit")
                    else:
                        limit -= 1
                        result = _recover(slot, snapshot, probe, result)
        results.append(result)
    return results


def impact(spec: dict, source: str, findings: list[Finding]) -> dict:
    """Plan from verified daily root repairs only. Save the findings for lineage."""
    days = [f.key[1] for f in findings if f.key[0] == source and f.state == "done"]
    if not days:
        return {"status": "no_impact", "steps": []}
    return reprocessing_plan.plan(spec, source, days, "corrected")
