"""Scheduled recovery for cooperating local full-replacement writers."""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass, field
from math import isfinite
from pathlib import Path

from . import catchup, daily
from . import multi_sink as ms
from . import source as src


@dataclass(frozen=True)
class Shipment:
    scope: src.Scope
    rows: src.Rows
    observed: bool = True


@dataclass(frozen=True)
class View:
    receipt: src.Evidence | None
    producer: src.Evidence | None
    delivery: Shipment
    witness: src.Evidence | None = None


@dataclass(frozen=True)
class Limits:
    reads: int = 1000
    writes: int = 32
    transforms: int = 2
    retries: int = 4
    interval: float = 0.05
    seconds: float = 30

    def __post_init__(self):
        for n in (self.reads, self.writes, self.transforms, self.retries):
            if type(n) is not int or n < 0:
                raise ValueError("invalid count")
        for t in (self.interval, self.seconds):
            if type(t) not in (int, float) or not isfinite(t) or t <= 0:
                raise ValueError("invalid timing")


@dataclass
class Report:
    reason: str = "pending"
    audits: list[src.Audit] = field(default_factory=list)
    events: list[str] = field(default_factory=list)
    used: dict[str, int] = field(default_factory=dict)
    result: ms.Result | daily.Progress | None = None
    verified: src.Check | None = None
    outstanding: tuple[src.Scope, ...] = ()
    witness_checks: list[src.Check] = field(default_factory=list)

    @property
    def partition_complete(self):
        return self.reason in ("complete", "other_partitions_pending")

    @property
    def complete(self):
        return self.reason == "complete"


Stop = ms.RecoveryStop

# cuts.intake was a boolean before witness support. Existing 0/1 rows retain
# their meaning and require explicit revalidation to advance to a higher level.
_LEVELS = {"producer": 0, "intake": 1, "witness": 2}


class _Run:
    def __init__(self, limits, latest, fenced, policy, apply):
        self.limits = limits
        self.deadline = time.monotonic() + limits.seconds
        self.report = Report()
        self.latest, self.fenced, self.policy, self.apply = (
            latest,
            fenced,
            policy,
            apply,
        )

    def clock(self):
        if time.monotonic() >= self.deadline:
            raise Stop("timeout")

    def take(self, name):
        self.clock()
        used = self.report.used
        if used.get(name, 0) >= getattr(self.limits, name):
            raise Stop(name + "_exhausted")
        used[name] = used.get(name, 0) + 1

    def pause(self, reason):
        self.report.events.append(reason)
        self.take("retries")
        time.sleep(min(self.limits.interval, max(0, self.deadline - time.monotonic())))
        self.clock()

    def read(self, label, fn, *args):
        while True:
            self.take("reads")
            try:
                value = fn(*args)
            except Stop:
                raise
            except PermissionError:
                self.pause(label + "_denied")
            except Exception:  # noqa: BLE001 - opaque provider failure
                self.pause(label + "_unknown")
            else:
                self.clock()
                return value

    def permit(self, label, fn, *args):
        if not fn:
            raise Stop(label + "_unapproved")
        while self.read(label, fn, *args) is not True:
            self.pause(label + "_denied")
            if self.current() != self.scope:
                raise Stop("changed_generation")
            if self.read("fence", self.fenced) is not True:
                raise Stop("fence_lost")
        return True

    def current(self):
        scope = self.read("latest", self.latest)
        if not isinstance(scope, src.Scope):
            raise Stop("unknown_scope")
        return scope

    def guard(self):
        if not self.fenced or self.read("fence", self.fenced) is not True:
            raise Stop("fence_lost")
        self.permit("policy", self.policy, self.scope)
        if self.current() != self.scope:
            raise Stop("changed_generation")
        if self.read("fence", self.fenced) is not True:
            raise Stop("fence_lost")
        return True

    def destination(self, name, sink):
        def publish(wanted, previous, commit):
            def check():
                commit()
                self.guard()
                self.take("writes")

            try:
                sink.publish(wanted, previous, check)
            except Stop:
                raise
            except PermissionError:
                self.report.events.append(name + "_write_denied")
                raise
            except Exception:
                self.report.events.append(name + "_commit_unknown")
                raise

        def inspect(stream):
            actual = self.read(name, sink.read, stream)
            if actual is not None and (
                not isinstance(actual, ms.Snapshot)
                or type(actual.generation) is not int
                or actual.generation < 1
            ):
                raise Stop("invalid_snapshot")
            return actual

        return daily.Destination(sink.identity, inspect, publish)


def _usable(check):
    return check.missing is not None and not (
        check.changed or check.extra or check.duplicates
    )


def _read_view(run, load, scope):
    def read_view():
        view = load(scope)
        d = view.delivery
        return View(
            view.receipt,
            view.producer,
            Shipment(d.scope, tuple((k, v) for k, v in d.rows), d.observed),
            getattr(view, "witness", None),
        )

    view = run.read("load", read_view)
    while view.delivery.observed is not True:
        run.pause("incomplete_read")
        view = run.read("load", read_view)
    return view


def _obtain(run, view, supply, full, journal, mode):
    scope = run.scope
    shipment = view.delivery
    if shipment.scope != scope:
        raise Stop("wrong_delivery")
    rows = tuple((k, v) for k, v in shipment.rows)
    if mode == "producer":
        evidence = view.producer
        unknown = src.Check(scope, "intake_unchecked")
        final = src.compare(scope, rows, evidence, observed=shipment.observed)
        audit = src.Audit(unknown, final, unknown)
        checks = (final,)
    else:
        evidence = view.receipt
        audit = src.audit(
            scope, evidence, view.producer, rows, observed=shipment.observed
        )
        final = audit.end_to_end
        checks = (audit.origin, audit.transit, final)
    run.report.audits.append(audit)
    if mode == "witness":
        # Keep audit.origin, transit and end_to_end relative to the receipt.
        # The independent pre-intake close covers losses shared by all three.
        evidence = view.witness
        final = src.compare(scope, rows, evidence, observed=shipment.observed)
        if final.missing is None:
            before = src.Check(scope, final.reason)
        elif audit.end_to_end.missing is None:
            before = src.Check(scope, "receipt_" + audit.end_to_end.reason)
        else:
            before = src._compare_entries(
                scope, view.receipt.entries, dict(evidence.entries)
            )
        run.report.witness_checks.append(before)
        if not _usable(before):
            raise Stop("witness_" + before.reason)
        checks += (final,)
    if journal:
        journal.bind(
            evidence, view.producer, view.receipt if mode == "witness" else None
        )
    for check in checks:
        if not _usable(check):
            raise Stop(check.reason)
    if final.ok:
        return rows, evidence
    if not run.apply or not supply:
        raise Stop("awaiting_supply")
    missing = tuple(
        sorted(dict(evidence.entries).keys() - {src.fingerprint(k) for k, _ in rows})
    )

    def fetch():
        run.guard()
        run.report.events.append("request_full" if full else "request_keys")
        response = supply(scope, None if full else missing)
        if response is None:
            return None
        return Shipment(
            response.scope, tuple((k, v) for k, v in response.rows), response.observed
        )

    response = run.read("supply", fetch)
    if response is None or response.observed is not True:
        raise Stop("awaiting_supply")
    if response.scope != scope:
        raise Stop("wrong_supply")
    combined = response.rows if full else rows + response.rows
    check = src.compare(scope, combined, evidence)
    if not check.ok:
        raise Stop("supply_" + check.reason)
    run.report.events.append("recollected")
    return combined, evidence


def _reserve(db, run, mode, *, commit=True):
    """Pin stronger evidence and keep a durable list of unfinished partitions."""
    scope = run.scope
    if run.apply:
        run.guard()
        db.execute("CREATE TABLE IF NOT EXISTS strict_jobs(job PRIMARY KEY)")
        db.execute("""CREATE TABLE IF NOT EXISTS pending(
            job,day,version,revision,generation,PRIMARY KEY(job,day))""")
    if (
        mode != "witness"
        and db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='witness_jobs'"
        ).fetchone()
        and db.execute(
            "SELECT 1 FROM witness_jobs WHERE job=?", (scope.job,)
        ).fetchone()
    ):
        raise Stop("witness_required")
    if (
        mode == "producer"
        and db.execute("SELECT 1 FROM strict_jobs WHERE job=?", (scope.job,)).fetchone()
    ):
        raise Stop("intake_required")
    if run.apply:
        if (
            db.execute("SELECT 1 FROM sqlite_master WHERE name='cuts'").fetchone()
            and db.execute(
                "SELECT 1 FROM cuts WHERE stream=? AND generation>?",
                (ms.digest([scope.job, scope.day]), scope.generation),
            ).fetchone()
        ):
            raise Stop("stale_delivery")
        if mode != "producer":
            db.execute("INSERT OR IGNORE INTO strict_jobs VALUES(?)", (scope.job,))
        if mode == "witness":
            db.execute("CREATE TABLE IF NOT EXISTS witness_jobs(job PRIMARY KEY)")
            db.execute("INSERT OR IGNORE INTO witness_jobs VALUES(?)", (scope.job,))
        db.execute(
            """INSERT INTO pending VALUES(?,?,?,?,?)
            ON CONFLICT(job,day) DO UPDATE SET version=excluded.version,
            revision=excluded.revision,generation=excluded.generation
            WHERE excluded.generation>pending.generation""",
            (
                scope.job,
                scope.day,
                scope.input_version,
                scope.revision,
                scope.generation,
            ),
        )
        run.guard()
        if commit:
            db.commit()
    run.report.outstanding = _pending(db, scope.job)


def _pending(db, job):
    return tuple(
        src.Scope(*row)
        for row in db.execute("SELECT * FROM pending WHERE job=? ORDER BY day", (job,))
    )


class _Journal:
    """Immutable reservations and deterministic projection cache, under directory lock."""

    def __init__(self, db, run):
        self.db, self.run = db, run
        s = run.scope
        self.key = (ms.digest([s.job, s.day]), s.generation)
        if run.apply:
            run.guard()
            db.execute("""CREATE TABLE IF NOT EXISTS cuts(
                stream, generation, version, revision, seal, projection, checksum, producer, intake DEFAULT 0,
                PRIMARY KEY(stream,generation), UNIQUE(stream,version))""")
        latest = db.execute(
            "SELECT max(generation) FROM cuts WHERE stream=?", self.key[:1]
        ).fetchone()[0]
        if latest and latest > s.generation:
            raise Stop("stale_delivery")
        prior = db.execute(
            "SELECT version, revision FROM cuts WHERE stream=? AND generation=?",
            self.key,
        ).fetchone()
        if prior and prior != (s.input_version, s.revision):
            raise Stop("generation_conflict")
        if run.apply and not prior:
            try:
                db.execute(
                    "INSERT INTO cuts VALUES(?,?,?,?,NULL,NULL,NULL,NULL,0)",
                    self.key + (s.input_version, s.revision),
                )
                run.guard()
                db.commit()
            except sqlite3.IntegrityError:
                raise Stop("version_reused") from None

    def _bind_receipt(self, receipt):
        # Earlier intake-only runs stored their receipt in cuts.seal. In
        # witness mode that column binds the independent sender's close.
        legacy = self.db.execute(
            "SELECT seal FROM cuts WHERE stream=? AND generation=? AND intake=1",
            self.key,
        ).fetchone()
        if legacy and legacy != (receipt.seal,):
            raise Stop("receipt_conflict")
        if self.db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='receipts'"
        ).fetchone():
            bound = self.db.execute(
                "SELECT seal FROM receipts WHERE stream=? AND generation=?",
                self.key,
            ).fetchone()
            if bound:
                if bound != (receipt.seal,):
                    raise Stop("receipt_conflict")
                return
        if self.run.apply:
            self.db.execute("""CREATE TABLE IF NOT EXISTS receipts(
                stream,generation,seal,PRIMARY KEY(stream,generation))""")
            self.db.execute(
                "INSERT INTO receipts VALUES(?,?,?)", self.key + (receipt.seal,)
            )
            self.run.guard()
            self.db.commit()

    def bind(self, evidence, producer, receipt=None):
        if receipt is not None:
            self._bind_receipt(receipt)
        if src.compare(self.run.scope, (), producer).missing is not None:
            prior = self.db.execute(
                "SELECT producer FROM cuts WHERE stream=? AND generation=?", self.key
            ).fetchone()
            if prior and prior[0] and prior[0] != producer.seal:
                raise Stop("producer_conflict")
            if self.run.apply and not prior[0]:
                self.db.execute(
                    "UPDATE cuts SET producer=? WHERE stream=? AND generation=?",
                    (producer.seal,) + self.key,
                )
                self.run.guard()
                self.db.commit()
        if src.compare(self.run.scope, (), evidence).missing is None:
            return
        self.seal = evidence.seal
        row = self.db.execute(
            "SELECT seal FROM cuts WHERE stream=? AND generation=?", self.key
        ).fetchone()
        if row and row[0] and row[0] != self.seal:
            raise Stop("generation_conflict")
        if self.run.apply and not row[0]:
            self.db.execute(
                "UPDATE cuts SET seal=? WHERE stream=? AND generation=?",
                (self.seal,) + self.key,
            )
            self.run.guard()
            self.db.commit()

    def project(self, rows, transform, sinks):
        identities = {k: s.identity for k, s in sinks.items()}
        row = self.db.execute(
            "SELECT projection,checksum FROM cuts WHERE stream=? AND generation=?",
            self.key,
        ).fetchone()
        if row and row[0]:
            if ms.digest([self.seal, identities, row[0]]) != row[1]:
                raise Stop("projection_conflict")
            self.run.report.events.append("projection_reused")
            return json.loads(row[0])
        self.run.take("transforms")
        if self.run.apply:
            self.run.guard()
        values = {k: dict(v) for k, v in transform(rows).items()}
        if values.keys() != sinks.keys() or any(
            type(k) is not str or type(v) is not str
            for m in values.values()
            for k, v in m.items()
        ):
            raise Stop("invalid_projection")
        payload = ms.encode(values)
        if self.run.apply:
            self.db.execute(
                "UPDATE cuts SET projection=?,checksum=? WHERE stream=? AND generation=?",
                (payload, ms.digest([self.seal, identities, payload])) + self.key,
            )
            self.run.guard()
            self.db.commit()
        return values


def _mark_verified(db, journal, mode):
    db.execute(
        "UPDATE cuts SET intake=? WHERE stream=? AND generation=?",
        (_LEVELS[mode],) + journal.key,
    )


def _prior(path, scope, mode, cache):
    """Include pre-upgrade failures and closures lacking required evidence."""
    if not path.exists():
        return ()
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        checks = src.history(db, scope.job)
    if (
        cache is not None
        and not cache.execute(
            "SELECT 1 FROM sqlite_master WHERE name='cuts'"
        ).fetchone()
    ):
        cache = None
    pending = []
    for check in checks:
        other = check.scope
        if other.day == scope.day:
            continue
        if not check.ok or (
            mode != "producer"
            and (
                cache is None
                or not cache.execute(
                    "SELECT 1 FROM cuts WHERE stream=? AND generation=? AND version=? AND revision=? AND intake>=?",
                    (
                        ms.digest([other.job, other.day]),
                        other.generation,
                        other.input_version,
                        other.revision,
                        _LEVELS[mode],
                    ),
                ).fetchone()
            )
        ):
            pending.append(other)
    return tuple(pending)


def _check_registered(store, scope, rows, evidence):
    with catchup._connection(store) as db:
        if not any(c.scope == scope and c.ok for c in src.history(db)):
            raise Stop("unregistered")
        seal = db.execute(
            "SELECT seal FROM source_checks WHERE stream=?", (scope.day,)
        ).fetchone()
        current = next(
            (s for s in catchup._plan(db).latest if s.day == scope.day), None
        )
        if (
            seal != (evidence.seal,)
            or current is None
            or current.generation != scope.generation
            or current.input_version != scope.input_version
            or current.rows != tuple(sorted(rows))
        ):
            raise Stop("generation_conflict")


def recover(
    ledger: Path,
    sinks,
    *,
    latest,
    load,
    supply=None,
    full=False,
    mode="intake",
    transform=None,
    apply=False,
    policy=None,
    fenced=None,
    authorize=None,
    limits=Limits(),
    store=None,
    approved_store=None,
    approve_sql=None,
    arrived=None,
    as_of=None,
) -> Report:
    """Run one scheduled partition. latest() must stay within one job and day.

    load(scope) returns View. supply(scope, key_hashes_or_None) returns Shipment.
    mode="producer" skips intake. mode="witness" requires a pre-intake close.
    Applying a stronger mode pins that requirement for the entire job.
    policy(scope), fenced(), authorize(name, snapshot) require literal True.
    With store, use daily SQL and aggregate publication instead of transform.
    """
    if mode not in _LEVELS:
        raise ValueError("unknown evidence mode")
    if type(apply) is not bool or type(full) is not bool or not sinks:
        raise ValueError("invalid mode or destinations")
    ledger = Path(ledger).resolve()
    cache = ledger.with_name(ledger.name + ".recovery")
    if store is not None:
        store = Path(store).resolve()
        cache = store.with_name(store.name + ".recovery")
        if transform or store == ledger or ledger == cache:
            raise ValueError("daily requires dedicated stores and built-in transform")
    run = _Run(limits, latest, fenced, policy, apply)
    report = run.report
    targets = {k: run.destination(k, v) for k, v in sinks.items()}

    def allow(name, snapshot):
        if report.used.get("writes", 0) >= limits.writes:
            raise Stop("writes_exhausted")
        run.permit(name, authorize, name, snapshot)
        return run.guard()

    def sql(plan):
        run.permit("sql", approve_sql, plan)
        run.guard()
        run.take("transforms")
        run.take("writes")
        return True

    def validate_store(scope):
        report.verified = report.result = None
        if apply:
            run.guard()
        if store:
            with catchup._connection(store) as db:
                identity, job, revision, _ = catchup._identity(db)
                end = db.execute("SELECT max(day) FROM calendar").fetchone()[0]
            if (job, revision) != (scope.job, scope.revision) or (
                apply and identity != approved_store
            ):
                raise Stop("unapproved_store")

            return end

    def attempt(scope, db_cache, end):
        start = len(report.events)
        if store:

            def delivery(rows, evidence, observed=True):
                day = catchup.Source(
                    scope.day,
                    arrived or scope.day,
                    scope.generation,
                    scope.input_version,
                    tuple(sorted(rows)),
                )
                return daily.Delivery(day, evidence, observed=observed)

        if apply or cache.exists():
            _reserve(db_cache, run, mode)
        if apply:
            if store:
                if as_of and as_of > end:
                    run.guard()
                    catchup.advance(store, as_of)
                run.guard()
                checks = daily._collect(
                    store,
                    [delivery((), None, False)],
                    lambda _: run.guard(),
                )
                if checks[0].reason != "no_evidence":
                    raise Stop(checks[0].reason)
            else:
                hold = ms.reconcile_source(
                    ledger,
                    scope,
                    (),
                    None,
                    targets,
                    observed=False,
                    apply=True,
                    fenced=run.guard,
                )
                if hold.source_check.reason != "no_evidence":
                    raise Stop(hold.source_check.reason)
        if not apply and not cache.exists():
            journal = None
        else:
            journal = _Journal(db_cache, run)

        prior = _prior(store or ledger, scope, mode, db_cache if journal else None)
        report.outstanding = tuple(dict.fromkeys((*report.outstanding, *prior)))
        if store and apply and prior:
            # Older producer-only dates must be checked again before contributing
            # to rolling and monthly outputs under a stricter policy.
            holds = [
                daily.Delivery(
                    catchup.Source(s.day, s.day, s.generation, s.input_version, ()),
                    None,
                    False,
                )
                for s in prior
            ]
            daily._collect(store, holds, lambda _: run.guard())

        view = _read_view(run, load, scope)
        rows, evidence = _obtain(run, view, supply, full, journal, mode)
        report.verified = src.compare(scope, rows, evidence)
        if not report.verified.ok:
            raise Stop(report.verified.reason)
        if apply:
            run.guard()
        elif run.current() != scope:
            raise Stop("changed_generation")
        options = {"authorize": allow, "fenced": run.guard, "budget": limits.writes + 1}
        if store:
            if not apply:
                _check_registered(store, scope, rows, evidence)
            result = daily._run_locked(
                store,
                ledger,
                targets,
                deliveries=[delivery(rows, evidence)] if apply else None,
                approved_store=approved_store if apply else None,
                approve_sql=sql,
                recheck_sql=lambda plan: run.permit("sql", approve_sql, plan),
                **options,
            )
        else:

            def identity(data):
                return {key: {k: str(v) for k, v in data} for key in targets}

            def project(data):
                if journal:
                    return journal.project(data, transform or identity, targets)
                run.take("transforms")
                return (transform or identity)(data)

            result = ms.reconcile_source(
                ledger,
                scope,
                rows,
                evidence,
                targets,
                transform=project,
                apply=apply,
                **options,
            )
        report.result = result
        if isinstance(result, ms.Result):
            prior = tuple(
                dict.fromkeys((*prior, *(c.scope for c in result.outstanding)))
            )
        if (
            apply
            and mode != "producer"
            and (
                result.source_check.ok
                if isinstance(result, ms.Result)
                else all(c.ok for c in result.attempts)
            )
        ):
            _mark_verified(db_cache, journal, mode)
            run.guard()
            db_cache.commit()
        if apply:
            run.guard()
        elif run.current() != scope:
            raise Stop("changed_generation")
        if not result.complete:
            if any(
                event.endswith(("_write_denied", "_commit_unknown"))
                for event in report.events[start:]
            ):
                raise Stop("recheck_publication")
            if isinstance(result, ms.Result) and not result.source_check.ok:
                raise Stop(result.source_check.reason)
            raise Stop("incomplete")
        if apply:
            if store:
                db_cache.executemany(
                    "DELETE FROM pending WHERE job=? AND day=? AND generation=? AND version=? AND revision=?",
                    [
                        (
                            scope.job,
                            c.scope.day,
                            c.scope.generation,
                            c.scope.input_version,
                            c.scope.revision,
                        )
                        for c in result.checks
                        if c.ok
                    ],
                )
            else:
                db_cache.execute(
                    "DELETE FROM pending WHERE job=? AND day=? AND generation=?",
                    (scope.job, scope.day, scope.generation),
                )
            run.guard()
            db_cache.commit()
            report.outstanding = _pending(db_cache, scope.job)
        report.outstanding = tuple(dict.fromkeys((*report.outstanding, *prior)))
        report.reason = "other_partitions_pending" if report.outstanding else "complete"

    try:
        first = run.current()
        with daily._exclusive(
            (store or ledger).parent, apply, lambda: run.pause("busy")
        ):
            previous = first
            while True:
                scope = run.current()
                if (scope.job, scope.day) != (first.job, first.day):
                    raise Stop("wrong_scope")
                if scope != previous:
                    if scope.generation <= previous.generation:
                        raise Stop("generation_conflict")
                    report.events.append("refreshed")
                try:
                    run.scope = scope
                    if apply:
                        run.guard()
                    end = validate_store(scope)
                    path = (
                        cache
                        if apply
                        else (
                            cache.as_uri() + "?mode=ro"
                            if cache.exists()
                            else ":memory:"
                        )
                    )
                    with closing(sqlite3.connect(path, uri=True)) as db_cache:
                        attempt(scope, db_cache, end)
                    break
                except Stop as exc:
                    if str(exc) not in ("changed_generation", "recheck_publication"):
                        raise
                    previous = scope
                    run.pause(str(exc))
    except Stop as exc:
        report.reason = str(exc)
    except Exception as exc:  # noqa: BLE001 - scheduler boundary
        report.reason = "failed_" + type(exc).__name__
    return report
