"""Closed local snapshots, independent comparisons and optional new generations."""
from __future__ import annotations

import base64
import hashlib
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from .recovery_flow import Check, Work

from . import bad_records as records
from .data_audit import Audit, Evidence, Rows, audit
from .incremental import Page, Plan, Result, Source, collect

RAW = (("ordinal", "int"), ("payload", "str"))


def csv_page(snapshot: str, ordinal: int, data: bytes, cursor: str | None) -> Page:
    """One whole file, numbered from one. No decoding or line splitting here."""
    payload = base64.b64encode(data).decode("ascii")
    return Page(snapshot, (dict(ordinal=ordinal, payload=payload),), cursor)


@dataclass(frozen=True, repr=False)
class Batch:
    plan: Plan
    schema: records.Schema
    reference: Rows
    published: Rows
    observe: Callable[[], Evidence]
    rule: str = "copy"
    # Ordered, independently supplied (public alias, SHA-256) pairs for raw CSV.
    manifest: tuple[tuple[str, str], ...] | None = None
    limits: records.Limits = records.Limits()


@dataclass(frozen=True)
class Review:
    status: str
    progress: Result
    inspection: records.Report | None = None
    landing: Audit | None = None
    publication: Audit | None = None
    output_records: records.Report | None = None
    correction: str = "none"
    consumer: Audit | None = None
    reason: str = ""


@dataclass(frozen=True, repr=False)
class Backfill:
    """Reviewed single-source local registration, never an orchestrator retry."""
    plan: Plan
    work: Work
    spec: dict
    journal: Path
    probe: Callable[[Work], Check]
    observations: Callable[[], list[dict]]
    original: Evidence
    original_sha256: str
    consumer: records.CSV
    observe_consumer: Callable[[], Evidence]


def _observe(batch, observer, rule):
    p = batch.plan
    e = observer()
    if (type(e) is not Evidence or e.rule != batch.rule or
            (e.job, e.partition, e.schema_id, e.run_id, e.input_version) !=
            (p.job, p.window, p.schema_version, p.run_id, p.snapshot)):
        raise ValueError("scope")
    return replace(e, rule=rule)


def _limit(alias):
    issue = records.Issue(records.Location(alias), "limit")
    return records.Report("hold", (issue,), None, None), ()


def _rows(batch, progress):
    p = batch.plan
    if batch.manifest is None:
        if p.columns == RAW or tuple(n for n, _ in p.columns) != batch.schema.names:
            raise ValueError("columns")
        return None, progress.rows
    if (p.columns != RAW or p.key != ("ordinal",) or
            len(batch.manifest) != progress.pages or progress.count != progress.pages):
        raise ValueError("inventory")
    with TemporaryDirectory() as folder:
        files = []
        remaining = batch.limits.bytes
        if len(batch.manifest) > batch.limits.files:
            return _limit("batch")
        for i, ((alias, digest), row) in enumerate(zip(batch.manifest, progress.rows), 1):
            data = base64.b64decode(row["payload"], validate=True)
            if row["ordinal"] != i or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError("manifest")
            remaining -= len(data)
            if remaining < 0:
                return _limit(alias)
            path = Path(folder) / str(i)
            path.write_bytes(data)
            files.append(records.CSV(alias, path))
        report, rows = records._scan(tuple(files), batch.schema, True, batch.limits)
        if report.status != "valid":
            return report, ()
        return report, tuple(dict(zip(batch.schema.names, row)) for row in rows)


def _compare(batch, rows):
    before = _observe(batch, batch.observe, batch.rule)

    def pinned():
        observed = _observe(batch, batch.observe, batch.rule)
        if observed != before:
            raise ValueError("inventory changed")
        return observed

    # Check collection independently even if the publication used an older input.
    def collected():
        e = pinned()
        return replace(e, used_version=e.input_version, rule="copy")

    landing = audit(batch.schema, batch.reference, lambda: iter(rows), collected, rule="copy",
                    limits=batch.limits)
    output = audit(batch.schema, batch.reference, batch.published, pinned,
                   rule=batch.rule, limits=batch.limits)
    if before != batch.observe() or before != output.evidence:
        raise ValueError("inventory changed")
    return landing, output


def _stamps(batch):
    return tuple(records._stamp(f) for f in (batch.reference, batch.published)
                 if isinstance(f, records.CSV))


def review(path: Path, batch: Batch, registry: dict[str, Source] | None = None, *,
           write=False, create=False, backfill: Backfill | None = None,
           execute=False) -> Review:
    """Read by default. Collection and correction have separate opt-ins."""
    progress = collect(path, batch.plan, registry, write=write, create=create)
    result = Review("held", replace(progress, rows=()))
    if progress.status != "complete":
        return replace(result, reason=progress.reason or "incomplete")
    try:
        result = replace(result, reason="verify_manifest")
        inspection, rows = _rows(batch, progress)
        result = replace(result, inspection=inspection, reason="inspect_records")
        if inspection and inspection.status != "valid":
            return result
        stamps = _stamps(batch)
        if isinstance(batch.published, records.CSV):
            result = replace(result, output_records=records.inspect_csv(
                (batch.published,), batch.schema, limits=batch.limits))
        result = replace(result, reason="verify_inventory")
        landing, output = _compare(batch, rows)
        if stamps != _stamps(batch):
            return result
        result = replace(result, landing=landing, publication=output)
        if landing.status != "match":
            return replace(result, reason="verify_landing")
        if output.status == "unknown":
            return replace(result, reason=output.action)
        result = replace(result, reason="")
        if output.status == "match" or backfill is None:
            return replace(result, status=output.status)
        result = replace(result, correction="held", reason="verify_registration_or_snapshot")
        return _correct(path, batch, progress, rows, stamps, result, backfill, execute)
    except Exception:
        return result


def _correct(path, batch, progress, rows, stamps, result, reg, execute):
    from . import recovery_flow as flow

    w, e = reg.work, result.publication.evidence
    old = batch.published
    if (reg.plan != batch.plan or reg.original != e or len(e.partition) != 10
            or not isinstance(old, records.CSV)
            or w.key != (e.job, e.partition) or w.route != "backfill" or w.requires
            or w.file.version == e.output_version or not w.file.version
            or path.resolve() in (w.file.path, w.file.marker, reg.journal)
            or old.path.resolve() in (w.file.path, w.file.marker, reg.journal)
            or reg.consumer.path != w.file.path or not w.verify or not w.transform):
        return result

    def current():
        if (stamps != _stamps(batch) or collect(path, batch.plan) != progress
                or hashlib.sha256(old.path.read_bytes()).hexdigest() != reg.original_sha256
                or _compare(batch, rows) != (result.landing, result.publication)):
            raise ValueError("changed")

    observations = list(reg.observations())

    def probe(work):
        current()
        if list(reg.observations()) != observations:
            raise ValueError("history changed")
        return reg.probe(w)

    def verify(inputs, data):
        if w.verify(inputs, data) is not True:
            return False
        with TemporaryDirectory() as folder:
            candidate = Path(folder) / "candidate"
            candidate.write_bytes(data)

            def observe():
                original = batch.observe()
                if original != e:
                    raise ValueError("changed")
                return replace(e, used_version=e.input_version, output_version=w.file.version)

            return audit(batch.schema, batch.reference, records.CSV(
                "candidate", candidate, reg.consumer.delimiter), observe,
                rule=batch.rule, limits=batch.limits).status == "match"

    current()
    correction = flow.Correction(reg.spec, e.job, (e.partition,))
    outcome = flow.recover([replace(w, verify=verify)], observations, probe,
                           journal=reg.journal, execute=execute, limit=1,
                           correction=correction)["work"]
    state = outcome[0]["state"]
    # Only fixed recovery reasons cross this boundary.
    reason = outcome[0].get("reason")
    allowed = {"policy hold", "unresolved other generation", "not closed",
               "outside dispatch window", "possible prior write", "publication uncertain",
               "unresolved or conflicting claim", "already claimed, inspect prior execution",
               "not independently authorized unstarted work", "invalid result",
               "generation changed or not due", "permit changed", "evidence changed"}
    if reason not in allowed:
        reason = "approval_required" if state == "planned" else "verify_recovery"
    result = replace(result, correction=state, reason=reason)
    if state not in ("done", "complete"):
        return result
    current()
    consumer = audit(batch.schema, batch.reference, reg.consumer,
                     lambda: _observe(batch, reg.observe_consumer, batch.rule),
                     rule=batch.rule, limits=batch.limits)
    current()
    ok = (consumer.status == "match" and consumer.evidence.output_version == w.file.version
          and hashlib.sha256(w.file.path.read_bytes()).hexdigest() == outcome[0]["digest"])
    return replace(result, consumer=consumer, status="verified" if ok else "held",
                   reason="" if ok else "verify_consumer")
