"""Daily repair and publication for dedicated, cooperating local stores."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from functools import wraps
from pathlib import Path

from . import catchup as c
from . import multi_sink as ms
from . import source as proof


@dataclass(frozen=True)
class Destination:
    """Bind external consumer reads and conditional writes to the Sink protocol."""

    identity: str
    read: Callable[[str], ms.Snapshot | None]
    publish: Callable[[ms.Snapshot, ms.Snapshot | None, Callable[[], None]], None]


@dataclass(frozen=True)
class Progress:
    sql: c.Plan
    publications: dict[tuple[str, str], ms.Result]
    published_through: str | None
    checks: tuple[proof.Check, ...] = ()
    attempts: tuple[proof.Check, ...] = ()

    @property
    def complete(self):
        return self.published_through == self.sql.as_of and all(
            r.ok for r in self.attempts
        )


def publication(output: c.Output, sources: Mapping[str, c.Source]) -> ms.Batch:
    """Derive a stable stream and increasing generation from immutable dependencies."""
    end = c._date(output.through)
    start = output.partition
    if output.kind == "rolling7":
        start = end.fromordinal(max(1, end.toordinal() - 6)).isoformat()
    # Off dates can acquire a source later. Registered days cannot become off.
    generation = end.toordinal() + sum(
        source.generation
        for day, source in sources.items()
        if start <= day <= output.through
    )
    return ms.Batch(
        ms.encode([output.job, output.kind]),
        output.partition,
        output.input_version,
        output.revision,
        generation,
        ms.digest([output.scope, output.through, output.rows]),
    )


@contextmanager
def _exclusive(directory, write, wait=None):
    import fcntl
    import os

    fd = os.open(directory, os.O_RDONLY)
    try:
        mode = fcntl.LOCK_EX if write else fcntl.LOCK_SH
        if wait is None:
            fcntl.flock(fd, mode)
        else:
            while True:
                try:
                    fcntl.flock(fd, mode | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    wait()
        yield
    finally:
        os.close(fd)


def _serialize(function):
    @wraps(function)
    def locked(store, *args, **kwargs):
        with _exclusive(store.parent, kwargs.get("approved_store") is not None):
            return function(store, *args, **kwargs)

    return locked


@dataclass(frozen=True)
class Delivery:
    source: c.Source
    evidence: proof.Evidence | None
    observed: bool = True


def _collect(store, deliveries, guard):
    attempts = []
    with c._connection(store, True) as db:
        _, job, revision, _ = c._identity(db)
        if not c._protected(db):
            db.execute(proof.SCHEMA)
        for delivery in deliveries:
            src = delivery.source
            scope = proof.Scope(
                job, src.day, src.input_version, revision, src.generation
            )
            state = db.execute(
                "SELECT state FROM calendar WHERE day=?", (src.day,)
            ).fetchone()
            if not state or state == ("off",):
                raise ValueError("outside active calendar")
            check = proof.compare(
                scope, src.rows, delivery.evidence, observed=delivery.observed
            )
            latest = db.execute(
                "SELECT generation,digest FROM source WHERE day=? "
                "ORDER BY generation DESC LIMIT 1",
                (src.day,),
            ).fetchone()
            if latest and latest[0] > src.generation:
                attempts.append(proof.Check(scope, "stale_delivery"))
                continue
            if check.ok:
                digest = src.digest(job, revision)
                if latest and latest[0] == src.generation and latest[1] != digest:
                    check = proof.Check(scope, "generation_conflict")
                elif db.execute(
                    "SELECT 1 FROM source WHERE day=? AND version=? AND generation<>?",
                    (src.day, src.input_version, src.generation),
                ).fetchone():
                    check = proof.Check(scope, "version_reused")
            check = proof.record(db, src.day, check, delivery.evidence, True)
            attempts.append(check)
            if check.reason == "generation_conflict":
                db.execute(
                    "UPDATE calendar SET state='pending' WHERE day=?", (src.day,)
                )
            if check.ok:
                c._register(db, src, digest, job, revision)
                db.execute(
                    "UPDATE calendar SET state='ready' WHERE day=? AND state<>'ready'",
                    (src.day,),
                )
        guard("before_commit")
    return tuple(attempts)


def run(
    store: Path,
    ledger: Path,
    sinks: Mapping[str, ms.Sink],
    *,
    as_of: str | None = None,
    inputs: Iterable[tuple[c.Source, str]] = (),
    deliveries: Iterable[Delivery] | None = None,
    states: dict[str, str] | None = None,
    approved_store: str | None = None,
    approve_sql: Callable[[c.Plan], bool] | None = None,
    authorize: Callable[[str, ms.Snapshot], bool] | None = None,
    fenced: Callable[[], bool] | None = None,
    budget: int = 0,
    observer: Callable[[str], None] | None = None,
    recheck_sql: Callable[[c.Plan], bool] | None = None,
) -> Progress:
    """Inspect by default. Apply with explicit store approval and a live writer fence."""
    sinks = dict(sinks)
    inputs = tuple(inputs)
    if not sinks or ledger.resolve() == store or type(budget) is not int or budget < 0:
        raise ValueError(
            "expected separate ledger, destinations and nonnegative budget"
        )
    attempts = ()
    with c._connection(store) as db:
        initial = c._plan(db)
        protected = c._protected(db)
    if inputs and (protected or deliveries is not None):
        raise ValueError("use deliveries for independent verification")
    apply = approved_store is not None
    if apply:
        if approved_store != initial.store_id or not fenced or fenced() is not True:
            raise PermissionError("unapproved store or inactive fence")
        if observer:
            observer("collecting")

        def check_fence(point):
            if point == "before_commit" and fenced() is not True:
                raise PermissionError("inactive SQL fence")

        if as_of is not None or states:
            check_fence("before_commit")
            c.advance(store, initial.as_of if as_of is None else as_of, states=states)
        if deliveries is not None:
            attempts = _collect(store, deliveries, check_fence)
        for source, evidence in inputs:
            check_fence("before_commit")
            c.register(store, source, verified_digest=evidence)
        reviewed = c.plan(store)
        if (
            reviewed.changes
            and approve_sql
            and approve_sql(reviewed) is True
            and fenced() is True
        ):

            def commit_guard(point):
                if (
                    point == "before_commit"
                    and recheck_sql
                    and recheck_sql(reviewed) is not True
                ):
                    raise PermissionError("SQL approval expired")
                check_fence(point)

            c.repair(
                store, reviewed, approved_store=approved_store, observer=commit_guard
            )
    elif inputs or states or as_of or deliveries is not None:
        raise PermissionError("inventory changes require store approval")

    def observe(point):
        nonlocal budget
        if point == "before_commit":
            budget -= 1
        if observer:
            observer(point)

    # Keep source generations and SQL consumer rows fixed across both sweeps.
    with c._connection(store, apply) as db:
        plan = c._plan(db)
        if plan.store_id != initial.store_id:
            raise ValueError("store changed")
        sources = {s.day: s for s in plan.latest}
        pending = {change.expected.scope for change in plan.changes}
        failed = {change.expected.through for change in plan.changes}
        month_ends = {day[:7]: day for day, _ in plan.days}
        failed.update(
            month_ends[part[:7]] if kind == "monthly" else part
            for kind, part in plan.blocked
        )
        batches = {}
        for out in plan.expected:
            if out.scope in pending:
                continue
            batch = publication(out, sources)
            values = {key: str(amount) for key, amount in out.rows}
            targets = {name: ms.Target(sink, values) for name, sink in sinks.items()}
            batches[out.kind, out.partition] = batch, targets, out.through
            if apply and authorize and fenced() is True:
                ms._reconcile(
                    ledger,
                    batch,
                    targets,
                    apply=True,
                    authorize=authorize,
                    fenced=fenced,
                    budget=budget,
                    observer=observe,
                    daily_sweep=True,
                )

        results = {}
        for key, (batch, targets, through) in batches.items():
            result = ms._reconcile(
                ledger, batch, targets, False, None, None, 0, None, daily_sweep=True
            )
            results[key] = result
            if not result.complete:
                failed.add(through)
        through = None
        for day, state in plan.days:
            if day in failed or state in ("missing", "pending", "error"):
                break
            through = day
        return Progress(plan, results, through, proof.history(db), attempts)


# The recovery scheduler holds the same lock across source selection and publication.
_run_locked = run
run = _serialize(run)
