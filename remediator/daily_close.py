"""Close all deliveries in one schedule tick before publishing derived data."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from . import catchup, daily, source
from . import recollection as rc

_DEFAULTS = rc.Limits()


class _Group(rc._Run):
    """Charge one provider read per complete manifest, including commit checks."""

    staged = ()

    def head(self):
        return self.read("latest", lambda: tuple(self.latest()))

    def current(self):
        if self.head() != self.scopes:
            raise rc.Stop("changed_generation")
        return self.scope

    def fence(self):
        if not self.fenced or self.read("fence", self.fenced) is not True:
            raise rc.Stop("fence_lost")
        return True

    def guard(self):
        self.fence()
        for scope in (*self.scopes, *self.staged):
            self.permit("policy", self.policy, scope)
        self.current()
        return self.fence()


def _empty(scope):
    item = catchup.Source(
        scope.day, scope.day, scope.generation, scope.input_version, ()
    )
    return daily.Delivery(item, None, False)


def _inventory(run, db, store, as_of, mode):
    """Invalidate all affected dates before loading even the first delivery."""
    scopes = run.scopes
    days = {s.day for s in scopes}
    # Commit the entire reservation set together. A process can die between
    # updating this journal and invalidating a formerly valid SQL partition.
    if run.apply:
        db.execute("BEGIN IMMEDIATE")
    elif (
        db.execute(
            "SELECT count(*) FROM sqlite_master WHERE type='table' "
            "AND name IN ('pending', 'strict_jobs', 'cuts')"
        ).fetchone()[0]
        != 3
    ):
        raise rc.Stop("unregistered")
    for scope in scopes:
        run.scope = scope
        rc._reserve(db, run, mode, commit=False)
    if run.apply:
        run.guard()
        db.commit()
    with catchup._connection(store) as sql:
        registered = {c.scope for c in source.history(sql) if c.ok}
    pending = {s.day: s for s in rc._prior(store, scopes[0], mode, db)}
    for item in run.report.outstanding:
        if item not in registered:
            pending[item.day] = item
    for scope in scopes:
        prev = pending.get(scope.day)
        if prev and prev.generation > scope.generation:
            raise rc.Stop("stale_delivery")
        if prev and prev.generation == scope.generation and prev != scope:
            raise rc.Stop("generation_conflict")
        pending[scope.day] = scope
    # Keep new deliveries durable even when an older transformation is denied.
    staged = tuple(
        s for s in run.report.outstanding if s.day not in pending and s in registered
    )
    run.report.outstanding = (*pending.values(), *staged)
    if not run.apply:
        if pending.keys() - days:
            raise rc.Stop("prior_verification_required")
        return staged
    run.guard()
    catchup.advance(store, as_of)
    checks = daily._collect(
        store, [_empty(s) for s in pending.values()], lambda _: run.guard()
    )
    for check in checks:
        if check.reason != "no_evidence":
            raise rc.Stop(check.reason)
    return staged


def _stage(run, db, store, arrived, load, supply, mode, full):
    """Retain good daily source rows even if another delivery cannot be closed."""
    report = run.report
    valid = []
    problems = []
    for scope in run.scopes:
        run.scope = scope
        journal = rc._Journal(db, run)
        view = rc._read_view(run, load, scope)
        try:
            rows, seal = rc._obtain(run, view, supply, full, journal, mode)
        except rc.Stop as exc:
            # Source disagreement is durable for this cut. A policy change,
            # exhausted budget or lost exclusion must instead stop immediately.
            reason = str(exc)
            if reason.endswith("_exhausted") or reason in {
                "changed_generation",
                "fence_lost",
                "timeout",
                "policy_unapproved",
            }:
                raise
            report.events.append(reason)
            problems.append(reason)
            continue
        check = source.compare(scope, rows, seal)
        if not check.ok:
            raise rc.Stop(check.reason)
        report.verified = check
        if not run.apply:
            rc._check_registered(store, scope, rows, seal)
            continue
        item = catchup.Source(
            scope.day,
            arrived.get(scope.day, scope.day),
            scope.generation,
            scope.input_version,
            tuple(sorted(rows)),
        )
        valid.append((daily.Delivery(item, seal), journal))
    if valid:
        run.guard()
        checks = daily._collect(
            store, [item for item, _ in valid], lambda _: run.guard()
        )
        for check, (_, journal) in zip(checks, valid, strict=True):
            if check.ok:
                rc._mark_verified(db, journal, mode)
            else:
                problems.append(check.reason)
        run.guard()
        db.commit()
    if problems and not valid:
        raise rc.Stop(problems[0])
    return problems


def _materialize(run, db, store, approved_store, approve_sql):
    """Commit only SQL partitions whose entire dependency set was verified."""
    run.guard()
    plan = catchup.plan(store)
    if plan.store_id != approved_store:
        raise rc.Stop("unapproved_store")
    if plan.changes:
        run.permit("sql", approve_sql, plan)
        run.take("transforms")

        def commit(point):
            if point == "before_commit":
                run.permit("sql", approve_sql, plan)
                run.guard()
                run.take("writes")

        run.guard()
        plan = catchup.repair(
            store, plan, approved_store=approved_store, observer=commit
        )
    if plan.changes:
        raise rc.Stop("unverified_sql")

    # End the source reservation only after both consumer-facing SQL partitions
    # have been read back. External receipts are independent and stay pending
    # in the publication ledger. Replaying them needs fresh sink authorization.
    accepted = {
        (out.partition, out.input_version)
        for out in plan.expected
        if out.kind == "detail"
    }
    accepted &= {
        (out.partition, out.input_version)
        for out in plan.expected
        if out.kind == "daily"
    }
    db.executemany(
        "DELETE FROM pending WHERE job=? AND day=? AND version=? AND revision=? AND generation=?",
        [
            (s.job, s.day, s.input_version, s.revision, s.generation)
            for s in (*run.scopes, *run.staged)
            if (s.day, s.input_version) in accepted
        ],
    )
    run.guard()
    db.commit()
    run.report.outstanding = rc._pending(db, run.scope.job)
    run.staged = ()


def _publish(run, store, ledger, sinks, approved_store, authorize):
    def allow(name, wanted):
        if run.report.used.get("writes", 0) >= run.limits.writes:
            raise rc.Stop("writes_exhausted")
        # The destination wrapper checks all policies, heads, fence and
        # remaining write budget again at the adapter's commit point.
        return run.permit(name, authorize, name, wanted)

    targets = {k: run.destination(k, s) for k, s in sinks.items()}
    if run.apply:
        run.guard()
    return daily._run_locked(
        store,
        ledger,
        targets,
        approved_store=approved_store if run.apply else None,
        authorize=allow,
        fenced=run.fence,
        budget=run.limits.writes + 1,
    )


def recover_day(
    ledger,
    sinks,
    *,
    store,
    as_of,
    latest,
    load,
    arrived=None,
    supply=None,
    full=False,
    mode="intake",
    apply=False,
    policy=None,
    fenced=None,
    authorize=None,
    approved_store=None,
    approve_sql=None,
    limits=_DEFAULTS,
) -> rc.Report:
    """Recover one complete delivery manifest, with one shared limit per tick.

    latest() must repeatedly supply the same ordered tuple of current Scopes
    for *all* new and corrected dates. Re-submit an unresolved date until
    verified. Use the original arrival date on replay. A changed head requires
    a fresh scheduled call. Supply, authorization and evidence match recover().
    """
    if (
        mode not in rc._LEVELS
        or type(full) is not bool
        or type(apply) is not bool
        or not sinks
    ):
        raise ValueError("invalid mode or destinations")
    ledger, store = Path(ledger).resolve(), Path(store).resolve()
    cache = store.with_name(store.name + ".recovery")
    if ledger in (store, cache):
        raise ValueError("use dedicated store and ledger paths")
    catchup._date(as_of)
    run = _Group(limits, latest, fenced, policy, apply)
    report = run.report
    try:
        with daily._exclusive(store.parent, apply, lambda: run.pause("busy")):
            scopes = run.scopes = run.head()
            with catchup._connection(store) as sql:
                pin, job, revision, _ = catchup._identity(sql)
                first, last = sql.execute(
                    "SELECT min(day), max(day) FROM calendar"
                ).fetchone()
            if apply and (pin != approved_store or not approve_sql or not authorize):
                raise rc.Stop("unapproved_store")
            if as_of < last or (not apply and as_of != last):
                raise rc.Stop("wrong_cut")
            if (
                not scopes
                or any(
                    not isinstance(s, source.Scope)
                    or (s.job, s.revision) != (job, revision)
                    or not first <= s.day <= as_of
                    for s in scopes
                )
                or len({s.day for s in scopes}) != len(scopes)
            ):
                raise rc.Stop("invalid_manifest")
            run.scope = scopes[0]
            if apply:
                run.guard()
            elif not cache.exists():
                raise rc.Stop("unregistered")
            path = cache.as_uri() + ("?mode=rwc" if apply else "?mode=ro")
            with closing(sqlite3.connect(path, uri=True)) as db:
                staged = _inventory(run, db, store, as_of, mode)
                problems = _stage(
                    run, db, store, arrived or {}, load, supply, mode, full
                )
                run.current()
                if apply:
                    run.staged = staged
                    _materialize(run, db, store, approved_store, approve_sql)
                if problems:
                    raise rc.Stop(problems[0])
                result = report.result = _publish(
                    run, store, ledger, sinks, approved_store, authorize
                )
                if apply:
                    run.guard()
                report.outstanding = tuple(
                    dict.fromkeys(
                        (
                            *rc._pending(db, job),
                            *(c.scope for c in result.checks if not c.ok),
                        )
                    )
                )
                run.current()
                if (
                    result.complete
                    and not report.outstanding
                    and result.sql.as_of == as_of
                ):
                    report.reason = "complete"
                else:
                    report.reason = "incomplete"
    except rc.Stop as exc:
        report.reason = str(exc)
    except Exception as exc:  # noqa: BLE001 - opaque adapter boundary
        report.reason = "failed_" + type(exc).__name__
    return report
