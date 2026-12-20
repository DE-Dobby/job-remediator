from datetime import date, timedelta

import pytest

from remediator import catchup as c
from remediator import daily
from remediator import multi_sink as ms
from remediator.daily_example import SCOPE, example, initialize, stores
from remediator.recovery_testing import check_recovery


@pytest.fixture
def job(tmp_path):
    initialize(tmp_path, SCOPE)
    store = tmp_path / "sales.db"
    sinks = stores(tmp_path)
    args = store, tmp_path / "ledger.db", sinks
    permit = {
        "approved_store": (tmp_path / "permit").read_text(),
        "fenced": lambda: True,
        "approve_sql": lambda plan: True,
        "authorize": lambda name, snapshot: name in sinks,
        "budget": 500,
    }
    return args, permit


def source(index=0, generation=1, arrival=None):
    start = date.fromisoformat(SCOPE.partition)
    day = (start + timedelta(days=index)).isoformat()
    return c.Source(
        day, arrival or day, generation, f"v{generation}", (("x", generation),)
    )


def deliveries(*sources):
    return [(s, s.digest(SCOPE.job, SCOPE.revision)) for s in sources]


def test_authority(job):
    args, permit = job
    assert not daily.run(*args).complete
    assert not args[1].exists()
    with pytest.raises(PermissionError):
        daily.run(*args, inputs=deliveries(source()))
    for bad in ({"approved_store": "wrong"}, {"fenced": lambda: False}):
        with pytest.raises(PermissionError):
            daily.run(*args, **(permit | bad), inputs=deliveries(source()))
    assert not c.plan(args[0]).latest
    with pytest.raises(ValueError, match="unverified"):
        daily.run(*args, **permit, inputs=[(source(), "invalid")])
    rejected = daily.run(
        *args, **(permit | {"approve_sql": None}), inputs=deliveries(source())
    )
    assert rejected.sql.changes and not rejected.complete and not args[1].exists()
    denied = daily.run(*args, **(permit | {"authorize": lambda *_: False}))
    assert not denied.complete and not args[2]["sql"].path.exists()


def test_gap_late_correction_and_hold(job):
    args, permit = job
    last = source(8).day
    partial = daily.run(
        *args,
        **permit,
        as_of=last,
        inputs=deliveries(*(source(i) for i in range(1, 9))),
    )
    assert not partial.complete and partial.sql.collected_through is None
    assert ("monthly", SCOPE.partition) in partial.sql.blocked
    assert daily.run(*args, **permit, inputs=deliveries(source(arrival=last))).complete
    events = []
    done = daily.run(
        *args, **permit, inputs=deliveries(source(0, 2, last)), observer=events.append
    )
    assert done.complete and done.published_through == last
    assert done.sql.latest[0].arrived == last
    assert events.count("after_commit") == (2 + 7 + 1) * 3
    values = {(o.kind, o.partition): o.rows for o in done.sql.expected}
    assert values["monthly", SCOPE.partition] == (("total", 10),)
    assert values["rolling7", source(6).day] == (("total", 8),)
    assert values["rolling7", source(7).day] == (("total", 7),)
    with pytest.raises(ValueError, match="stale"):
        daily.run(*args, **permit, inputs=deliveries(source()))
    held = daily.run(*args, **permit, states={source(3).day: "pending"})
    assert held.published_through == held.sql.collected_through == source(2).day
    assert not daily.run(*args, **permit, inputs=deliveries(source(3))).complete


def test_unknown_commit_then_resume_and_drift(job):
    args, permit = job
    sinks = args[2]
    sql = sinks["sql"]
    committed = []

    def write(wanted, previous, guard):
        sql.publish(wanted, previous, guard)
        committed.append(wanted)
        raise OSError("lost response")

    def read(stream):
        if committed:
            raise OSError("offline")
        return sql.read(stream)

    sinks["sql"] = daily.Destination(sql.identity, read, write)
    first = daily.run(*args, **(permit | {"budget": 1}), inputs=deliveries(source()))
    key = ("detail", SCOPE.partition)
    assert not first.complete and first.publications[key].states["sql"] == "unknown"
    assert len(committed) == 1 and sql.read(committed[0].stream) == committed[0]
    sinks["sql"] = sql
    events = []
    resumed = daily.run(*args, **permit, observer=events.append)
    assert resumed.complete and events.count("after_commit") == 11
    assert resumed.publications[key].manifest == first.publications[key].manifest
    assert daily.run(*args).complete
    # Actual CSV damage must invalidate even an existing full receipt.
    (file,) = sinks["csv"].directory.glob(committed[0].stream + "-*.csv")
    file.write_text(file.read_text() + "extra,1\n")
    damaged = daily.run(*args, **permit)
    assert (
        not damaged.complete and damaged.publications[key].states["csv"] == "conflict"
    )
    sinks["csv"] = daily.Destination("different", read, write)
    with pytest.raises(ms.Conflict):
        daily.run(*args, **permit)


@pytest.mark.parametrize("empty", [True, False])
def test_integrated_recovery(empty):
    report = check_recovery(example(empty))
    report.assert_passed()
    assert bool(report.cases[-1].skipped) == empty
    assert report.cases[4].interrupted.writes == 1
    assert report.cases[4].actual.writes == 12
