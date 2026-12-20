import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest

from remediator import catchup, daily
from remediator import multi_sink as ms
from remediator import source as s
from remediator.multi_sink_local import CsvSink, SQLiteSink
from remediator.source_example import example

DAY = "2026-04-30"
NEXT = "2026-05-01"
SCOPE = s.Scope("orders", DAY, "one", "code", 1)
NEW = replace(SCOPE, generation=2, input_version="two")
ROWS = (("a", 2), ("b", 5))
WRITE = {
    "apply": True,
    "fenced": lambda: True,
    "authorize": lambda *_: True,
    "budget": 10,
}


def capture(scope=SCOPE, rows=ROWS):
    return s.capture(scope, iter(rows), closed=True, complete=True)


@pytest.mark.parametrize(
    ("received", "reason"),
    [
        (ROWS, "matched"),
        ((), "total_loss"),
        (ROWS[:1], "partial_loss"),
        ((("x", 2), ("b", 5)), "substitution"),
        (ROWS[:1] * 2, "duplicate"),
        ((("a", "2"), ("b", 5)), "changed"),
        (ROWS + (("q", 3),), "unexpected"),
    ],
)
def test_comparison(received, reason):
    assert s.compare(SCOPE, received, capture()).reason == reason


def test_unknown():
    proof = capture()
    for evidence, reason in [
        (None, "no_evidence"),
        (replace(proof, closed=False), "open"),
        (replace(proof, complete=False), "incomplete_evidence"),
        (replace(proof, entries=()), "invalid_evidence"),
        (capture(SCOPE, ROWS * 2), "invalid_evidence"),
        (capture(replace(SCOPE, job="other")), "wrong_scope"),
        (capture(replace(SCOPE, revision="other")), "wrong_scope"),
        (capture(replace(SCOPE, day=NEXT)), "wrong_scope"),
        (capture(replace(SCOPE, input_version="other")), "wrong_version"),
    ]:
        result = s.compare(SCOPE, (), evidence)
        assert result.reason == reason and result.missing is None
    assert s.compare(NEW, (), proof).reason == "stale_evidence"
    assert s.compare(SCOPE, (), proof, observed=False).reason == "incomplete_read"
    check = s.compare(SCOPE, (), capture(rows=[(f"secret{i}", 0) for i in range(20)]))
    assert (
        check.missing == 20 and len(check.sample) == 5 and "secret" not in repr(check)
    )


def test_example(tmp_path):
    example(tmp_path)


@pytest.fixture
def stores(tmp_path):
    return tmp_path / "ledger", {
        "sql": SQLiteSink(tmp_path / "db"),
        "csv": CsvSink(tmp_path / "csv"),
    }


def test_transform_and_resume(stores):
    ledger, sinks = stores
    calls = []

    def transform(rows):
        calls.append(rows)
        return {
            "sql": {k: str(v) for k, v in rows},
            "csv": {"sum": str(sum(v for _, v in rows))},
        }

    def run(rows, **options):
        return ms.reconcile_source(
            ledger, SCOPE, rows, capture(), sinks, transform=transform, **options
        )

    assert not run(ROWS[:-1], **WRITE).complete and not calls
    with sqlite3.connect(ledger) as db:
        assert not db.execute("SELECT * FROM batches").fetchall()
    events = []
    assert not run(ROWS, **(WRITE | {"observer": events.append, "budget": 1})).complete
    assert run(ROWS, **WRITE, observer=events.append).complete
    assert run(ROWS).complete and calls == [ROWS] * 3
    assert events.count("after_commit") == 2
    assert not run((), **WRITE).complete and not run(ROWS).complete
    assert run(ROWS, **(WRITE | {"budget": 0})).complete
    stream = ms.digest([SCOPE.job, DAY])
    assert sinks["csv"].read(stream).rows == (("sum", "7"),)
    assert sinks["sql"].read(stream).rows == (("a", "2"), ("b", "5"))
    with pytest.raises(ms.Conflict):
        ms.reconcile(
            ledger,
            ms.Batch("orders", DAY, "two", "code", 2, "d"),
            {k: ms.Target(v, {}) for k, v in sinks.items()},
            **WRITE,
        )


def test_multi_history_and_deletion(stores):
    ledger, sinks = stores

    def run(scope, rows, proof, **kwargs):
        return ms.reconcile_source(ledger, scope, rows, proof, sinks, **kwargs)

    assert run(SCOPE, ROWS, capture(), **WRITE).complete
    assert not run(NEW, (), None, **WRITE).complete
    later = replace(SCOPE, day=NEXT)
    current = run(later, ROWS, capture(later), **WRITE)
    assert current.complete and current.outstanding[0].scope == NEW
    assert not run(SCOPE, ROWS, capture()).complete
    assert run(SCOPE, ROWS, capture(), **WRITE).source_check.reason == "stale_delivery"
    assert run(NEW, (), capture(NEW, ()), **WRITE).complete
    assert not run(later, ROWS, capture(later)).outstanding


@pytest.fixture
def job(stores, tmp_path):
    store = tmp_path / "daily"
    catchup.initialize(store, SCOPE.job, SCOPE.revision, DAY)
    args = (store, *stores)
    opts = {
        "approved_store": catchup.plan(store).store_id,
        "approve_sql": lambda _: True,
        "fenced": lambda: True,
        "authorize": lambda *_: True,
        "budget": 50,
    }
    return args, opts


def shipment(scope, rows=ROWS, proof=None):
    src = catchup.Source(
        scope.day, scope.day, scope.generation, scope.input_version, rows
    )
    return daily.Delivery(src, proof)


def test_closed_correction_restart(job):
    args, opts = job
    old = shipment(SCOPE, ROWS, capture())
    assert daily.run(*args, **opts, deliveries=[old]).complete
    bad = shipment(NEW, ROWS[:1], capture(NEW))
    failed = daily.run(*args, **opts, deliveries=[bad])
    assert not failed.complete and not failed.publications
    assert failed.checks[0].missing == 1 and failed.checks[0].scope.day == DAY
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from pathlib import Path
from remediator import daily
from remediator.multi_sink_local import CsvSink, SQLiteSink
root = Path(sys.argv[1])
result = daily.run(root / 'daily', root / 'ledger',
                   {'sql': SQLiteSink(root / 'db'), 'csv': CsvSink(root / 'csv')})
assert not result.complete and result.sql.verified_through is None
assert result.checks[0].scope.generation == 2 and result.checks[0].missing == 1
""",
            str(args[0].parent),
        ],
        check=True,
    )
    again = daily.run(*args)
    assert not again.complete and again.published_through is None
    assert again.sql.verified_through is None and again.sql.latest == (old.source,)
    later = replace(SCOPE, day=NEXT)
    partial = daily.run(
        *args,
        **opts,
        as_of=NEXT,
        deliveries=[old, shipment(later, ROWS, capture(later))],
    )
    assert not partial.complete and partial.sql.collected_through is None
    assert ("rolling7", NEXT) in partial.sql.blocked and (
        "monthly",
        DAY[:7] + "-01",
    ) in partial.sql.blocked
    assert partial.publications["daily", NEXT].complete
    with pytest.raises(ValueError):
        daily.run(
            *args, **opts, inputs=[(bad.source, bad.source.digest("orders", "code"))]
        )
    good = shipment(NEW, ROWS, capture(NEW))
    assert daily.run(*args, **opts, deliveries=[good]).complete
    deletion = replace(NEW, generation=3, input_version="deleted")
    assert daily.run(
        *args, **opts, deliveries=[shipment(deletion, (), capture(deletion, ()))]
    ).complete
    assert daily.run(*args).sql.latest[0].rows == ()


def test_daily_concurrent_and_no_proof(job):
    args, opts = job
    assert not daily.run(*args, **opts, deliveries=[shipment(SCOPE)]).complete
    events = []

    def run(i):
        return daily.run(
            *args,
            **opts,
            observer=events.append,
            deliveries=[shipment(SCOPE, ROWS, capture())],
        )

    with ThreadPoolExecutor(2) as pool:
        assert all(r.complete for r in pool.map(run, range(2)))
    assert events.count("after_commit") == 8
    assert not daily.run(
        *args, **opts, deliveries=[shipment(NEW, (), capture())]
    ).complete
    assert daily.run(*args).checks[0].reason == "stale_evidence"


def test_concurrent_snapshot(stores):
    ledger, sinks = stores
    events = []

    def resume(_):
        return ms.reconcile_source(
            ledger, SCOPE, ROWS, capture(), sinks, observer=events.append, **WRITE
        )

    with ThreadPoolExecutor(2) as pool:
        assert all(result.complete for result in pool.map(resume, range(2)))
    assert events.count("after_commit") == 2


def test_inconsistent_close_cannot_replace_pinned_proof(stores):
    ledger, sinks = stores

    def run(rows, proof):
        return ms.reconcile_source(ledger, SCOPE, rows, proof, sinks, **WRITE)

    assert not run((), capture()).complete
    assert run((), capture(rows=())).source_check.reason == "generation_conflict"
    assert run(ROWS, capture()).complete


def test_enroll_existing_store(job):
    args, opts = job
    src = shipment(SCOPE).source
    assert daily.run(
        *args, **opts, inputs=[(src, src.digest(SCOPE.job, SCOPE.revision))]
    ).complete
    assert not daily.run(*args, **opts, deliveries=[]).complete
    assert not daily.run(*args).complete
    assert daily.run(
        *args, **opts, deliveries=[daily.Delivery(src, capture())]
    ).complete


def test_incomplete_read_is_not_confirmed_loss(job):
    args, opts = job
    delivery = replace(shipment(SCOPE, (), capture()), observed=False)
    pending = daily.run(*args, **opts, deliveries=[delivery])
    assert not pending.complete and not pending.sql.latest
    assert pending.checks[0].missing is None
    assert pending.checks[0].reason == "incomplete_read"
    with pytest.raises(ValueError):
        daily.run(*args, **opts, states={DAY: "off"})
