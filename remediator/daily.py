"""Daily repair and publication for dedicated, cooperating local stores."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import wraps
from pathlib import Path

from . import catchup as c
from . import multi_sink as ms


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

    @property
    def complete(self):
        return self.published_through == self.sql.as_of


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


def _serialize(function):
    @wraps(function)
    def locked(store, *args, **kwargs):
        import fcntl

        # Independent of SQLite transaction boundaries, released on process exit.
        import os

        fd = os.open(store.parent, os.O_RDONLY)
        try:
            fcntl.flock(
                fd,
                fcntl.LOCK_EX
                if kwargs.get("approved_store") is not None
                else fcntl.LOCK_SH,
            )
            return function(store, *args, **kwargs)
        finally:
            os.close(fd)

    return locked


@_serialize
def run(
    store: Path,
    ledger: Path,
    sinks: Mapping[str, ms.Sink],
    *,
    as_of: str | None = None,
    inputs: Iterable[tuple[c.Source, str]] = (),
    states: dict[str, str] | None = None,
    approved_store: str | None = None,
    approve_sql: Callable[[c.Plan], bool] | None = None,
    authorize: Callable[[str, ms.Snapshot], bool] | None = None,
    fenced: Callable[[], bool] | None = None,
    budget: int = 0,
    observer: Callable[[str], None] | None = None,
) -> Progress:
    """Inspect by default. Apply with explicit store approval and a live writer fence."""
    sinks = dict(sinks)
    inputs = tuple(inputs)
    if not sinks or ledger.resolve() == store or type(budget) is not int or budget < 0:
        raise ValueError(
            "expected separate ledger, destinations and nonnegative budget"
        )
    initial = c.plan(store)
    apply = approved_store is not None
    if apply:
        if approved_store != initial.store_id or not fenced or fenced() is not True:
            raise PermissionError("unapproved store or inactive fence")
        if observer:
            observer("collecting")

        def check_fence(point):
            if point == "before_commit" and fenced() is not True:
                raise PermissionError("inactive SQL fence")

        c.advance(store, initial.as_of if as_of is None else as_of, states=states)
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
            c.repair(
                store, reviewed, approved_store=approved_store, observer=check_fence
            )
    elif inputs or states or as_of:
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
                ms.reconcile(
                    ledger,
                    batch,
                    targets,
                    apply=True,
                    authorize=authorize,
                    fenced=fenced,
                    budget=budget,
                    observer=observe,
                )

        results = {}
        for key, (batch, targets, through) in batches.items():
            result = ms.reconcile(ledger, batch, targets)
            results[key] = result
            if not result.complete:
                failed.add(through)
        through = None
        for day, state in plan.days:
            if day in failed or state in ("missing", "pending", "error"):
                break
            through = day
        return Progress(plan, results, through)
