import multiprocessing
import os
from dataclasses import replace

import pytest

from remediator import catchup
from remediator import multi_sink as ms
from remediator import source as src
from remediator.multi_sink_local import SQLiteSink
from remediator.recollection import Limits, Shipment, View, recover
from remediator.recollection_example import example, fixture

S = src.Scope("orders", "2026-01-02", "v1", "r", 1)
NEW = replace(S, input_version="v2", generation=2)
ROWS = (("one", 1), ("two", 2), ("three", 3))


def proof(scope, rows):
    return src.capture(scope, rows, closed=True, complete=True)


def view(scope, rows=ROWS):
    e = proof(scope, rows)
    return View(e, e, Shipment(scope, rows))


def tick(root, **kwargs):
    options = {
        "latest": lambda: S,
        "load": view,
        "apply": True,
        "policy": lambda s: True,
        "fenced": lambda: True,
        "authorize": lambda n, s: True,
        "limits": Limits(interval=0.001),
        "sinks": {"db": SQLiteSink(root / "sink")},
    }
    return recover(root / "ledger", **(options | kwargs))


def test_local(tmp_path):
    example(tmp_path)


@pytest.mark.parametrize("full", [True, False])
def test_loss(tmp_path, full):
    p = fixture(tmp_path)
    requests = []

    def supply(s, keys):
        requests.append(keys)
        return p.supply(s, keys)

    result = tick(tmp_path, latest=p.latest, load=p.load, supply=supply, full=full)
    assert requests == [None if full else tuple(sorted(map(src.fingerprint, "bc")))]
    assert result.complete
    assert result.audits[0].origin.missing == result.audits[0].transit.missing == 1
    assert result.audits[0].end_to_end.missing == 2
    assert src.compare(p.latest(), (), p.load(p.latest()).producer).missing == 2


@pytest.mark.parametrize(
    "reply",
    [
        None,
        Shipment(NEW, ROWS),
        Shipment(S, ROWS[:-1]),
        Shipment(S, ROWS + ROWS),
        Shipment(S, (("one", "1"),) + ROWS[1:]),
        Shipment(S, ROWS, False),
    ],
)
def test_bad_response(tmp_path, reply):
    def lost(s):
        return replace(view(s), delivery=Shipment(s, ()))

    r = tick(tmp_path, load=lost, supply=lambda s, k: reply)
    assert not r.complete and not (tmp_path / "sink").exists()
    assert tick(tmp_path, load=lost, supply=lambda s, k: Shipment(s, ROWS)).complete


@pytest.mark.parametrize(
    "invalid",
    [
        None,
        proof(NEW, ROWS),
        proof(S, ROWS + ROWS),
        replace(proof(S, ROWS), closed=False),
        replace(proof(S, ROWS), seal="bad"),
        proof(S, (("one", 0),) + ROWS[1:]),
    ],
)
def test_bad_intake(tmp_path, invalid):
    r = tick(tmp_path, load=lambda s: replace(view(s), receipt=invalid))
    assert not r.complete and not (tmp_path / "sink").exists()


def test_policy_and_limits(tmp_path):
    assert not tick(tmp_path, apply=False).complete
    assert not tick(tmp_path, policy=lambda s: False).complete
    assert not tick(tmp_path, fenced=lambda: False).complete
    assert not list(tmp_path.iterdir())
    for name in ("transforms", "reads", "writes"):
        assert not tick(tmp_path, limits=Limits(**{name: 0})).complete
        assert not (tmp_path / "sink").exists()
    assert not tick(tmp_path, authorize=lambda *a: False).complete
    assert not (tmp_path / "sink").exists()
    assert tick(tmp_path).complete
    assert tick(tmp_path, apply=False).complete


def test_recheck(tmp_path):
    decisions = iter([False, True, False, True])

    class Flaky(SQLiteSink):
        failures = 1

        def read(self, stream):
            if self.failures:
                self.failures -= 1
                raise TimeoutError
            return super().read(stream)

        def publish(self, *a):
            super().publish(*a)
            raise OSError

    r = tick(
        tmp_path,
        sinks={"db": Flaky(tmp_path / "db")},
        authorize=lambda *_: next(decisions),
    )
    assert r.complete and r.used["writes"] == 1
    assert r.events == ["db_unknown", "db_denied", "db_denied", "db_commit_unknown"]


def test_correction(tmp_path):
    store = tmp_path / "daily"
    catchup.initialize(store, S.job, S.revision, S.day)
    key = catchup.plan(store).store_id
    options = {"store": store, "approved_store": key, "approve_sql": lambda p: True}
    assert tick(tmp_path, **options).complete
    blocked = tick(
        tmp_path,
        latest=lambda: NEW,
        load=lambda s: replace(view(s), receipt=None),
        **options,
    )
    assert not blocked.complete
    assert len(catchup.plan(store).blocked) == 4
    assert not tick(tmp_path, **options).complete
    assert (
        tick(tmp_path, latest=lambda: NEW, load=lambda s: view(s, ()), **options).reason
        == "producer_conflict"
    )
    assert tick(
        tmp_path,
        latest=lambda: replace(NEW, generation=3, input_version="v3"),
        load=lambda s: view(s, ()),
        **options,
    ).complete
    assert all(value == 0 for o in catchup.plan(store).expected for _, value in o.rows)


def _worker(root, barrier, crash=False):
    head = root / "generation"
    initial = True

    def latest():
        nonlocal initial
        scope = NEW if head.exists() else S
        if initial and barrier:
            initial = False
            barrier.wait(timeout=10)
        return scope

    class Flip(SQLiteSink):
        def publish(self, wanted, previous, guard):
            if not crash:
                head.touch()
            super().publish(wanted, previous, guard)
            if crash:
                os._exit(31)
            with (root / "writes").open("a") as f:
                print(wanted.generation, file=f)

    def project(rows):
        with (root / "projects").open("a") as f:
            print(rows[0][1], file=f)
        return {"db": {"v": str(rows[0][1])}}

    r = tick(
        root,
        latest=latest,
        load=lambda s: view(s, (("k", s.generation),)),
        transform=project,
        sinks={"db": Flip(root / "db")},
        limits=Limits(interval=0.01, retries=100),
    )
    assert r.complete, (r.reason, r.events)


def test_two_stale_readers(tmp_path):
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(2)
    workers = [
        context.Process(target=_worker, args=(tmp_path, barrier)) for _ in range(2)
    ]
    for p in workers:
        p.start()
    for p in workers:
        p.join(20)
        assert p.exitcode == 0
    assert (tmp_path / "projects").read_text().splitlines() == ["1", "2"]
    assert (tmp_path / "writes").read_text().splitlines() == ["2"]
    assert SQLiteSink(tmp_path / "db").read(ms.digest([S.job, S.day])).rows == (
        ("v", "2"),
    )


def test_crash(tmp_path):
    p = multiprocessing.get_context("spawn").Process(
        target=_worker, args=(tmp_path, None, True)
    )
    p.start()
    p.join(20)
    assert p.exitcode == 31
    _worker(tmp_path, None)
    assert (tmp_path / "projects").read_text().splitlines() == ["1"]
    assert not (tmp_path / "writes").exists()


def test_producer_only_and_upgrade(tmp_path):
    local = fixture(tmp_path)
    base = {"latest": local.latest, "supply": local.supply}
    legacy = {"mode": "producer", "load": local.load_producer}
    r = tick(tmp_path, **base, **legacy)
    assert r.complete and r.audits[0].origin.reason == "intake_unchecked"
    assert r.audits[0].transit.missing == 1
    assert not tick(tmp_path, **base, load=local.load_producer).complete
    assert tick(tmp_path, **base, **legacy).reason == "intake_required"
    assert tick(tmp_path, **base, load=local.load).reason == "generation_conflict"


def test_outstanding(tmp_path):
    assert tick(tmp_path).complete
    assert not tick(
        tmp_path, latest=lambda: NEW, load=lambda s: replace(view(s), producer=None)
    ).complete
    other = replace(S, day="2026-01-03")
    r = tick(tmp_path, latest=lambda: other)
    assert r.partition_complete and not r.complete and r.outstanding == (NEW,)
    assert r.result.outstanding[0].scope == NEW
    assert tick(tmp_path, latest=lambda: NEW).complete


def test_sql_revocation_and_shared_limit(tmp_path):
    store = tmp_path / "store"
    catchup.initialize(store, S.job, S.revision, S.day)
    options = {"store": store, "approved_store": catchup.plan(store).store_id}
    approvals = iter([True, False])
    r = tick(tmp_path, **options, approve_sql=lambda p: next(approvals, False))
    assert not r.complete and catchup.plan(store).changes
    r = tick(tmp_path, **options, approve_sql=lambda p: True, limits=Limits(writes=2))
    assert r.reason == "writes_exhausted" and r.used["writes"] == 2
    assert not catchup.plan(store).changes
    r = tick(tmp_path, **options, approve_sql=lambda p: False)
    assert r.complete and r.used["writes"] == 3


def test_daily_group(tmp_path):
    from remediator import daily

    store = tmp_path / "store"
    catchup.initialize(store, S.job, S.revision, S.day)

    def delivery(s):
        day = catchup.Source(
            s.day, s.day, s.generation, s.input_version, tuple(sorted(ROWS))
        )
        return daily.Delivery(day, proof(s, ROWS) if s == S else None)

    r = daily.run(
        store,
        tmp_path / "log",
        {"db": SQLiteSink(tmp_path / "db")},
        approved_store=catchup.plan(store).store_id,
        deliveries=[delivery(S), delivery(NEW)],
        approve_sql=lambda p: True,
        authorize=lambda *_: True,
        fenced=lambda: True,
        budget=10,
    )
    assert r.attempts[0].ok and not r.complete and not r.publications


def test_expired_and_unknown(tmp_path):
    import time

    def latest():
        time.sleep(0.01)
        return S

    assert (
        tick(tmp_path, latest=latest, limits=Limits(seconds=0.001)).reason == "timeout"
    )
    responses = iter([False, True])

    def load(s):
        return replace(view(s), delivery=Shipment(s, ROWS, next(responses)))

    r = tick(tmp_path, load=load)
    assert r.complete and "incomplete_read" in r.events


def test_partial_authority(tmp_path):
    sinks = {name: SQLiteSink(tmp_path / name) for name in ("a", "b")}
    r = tick(tmp_path, sinks=sinks, authorize=lambda name, s: name == "a")
    assert not r.complete and r.used["writes"] == 1
    r = tick(tmp_path, sinks=sinks, authorize=lambda name, s: name == "b")
    assert r.complete and r.used["writes"] == 1 and "projection_reused" in r.events


def test_real_denial_and_fence_loss(tmp_path):
    class Denied(SQLiteSink):
        denied = True

        def publish(self, *args):
            if self.denied:
                self.denied = False
                raise PermissionError
            super().publish(*args)

    r = tick(tmp_path, sinks={"db": Denied(tmp_path / "db")})
    assert r.complete and "db_write_denied" in r.events and r.used["writes"] == 1

    class Lost(SQLiteSink):
        live = True

        def publish(self, *args):
            self.live = False
            super().publish(*args)

    sink = Lost(tmp_path / "db")
    r = tick(tmp_path, latest=lambda: NEW, sinks={"db": sink}, fenced=lambda: sink.live)
    assert r.reason == "fence_lost"
    assert sink.read(ms.digest([S.job, S.day])).generation == 1


def test_producer_transient_and_missing(tmp_path):
    local = fixture(tmp_path)
    local.intake.unlink()

    def load(s):
        if not calls:
            calls.append(1)
            raise OSError
        return local.load_producer(s)

    calls = []
    r = tick(
        tmp_path, mode="producer", latest=local.latest, load=load, supply=local.supply
    )
    assert r.complete and r.events[0] == "load_unknown"
    assert not tick(tmp_path, latest=local.latest, load=local.load).complete
    assert (
        tick(tmp_path, mode="producer", latest=local.latest, load=load).reason
        == "intake_required"
    )


def test_upgrade_pending(tmp_path):
    sinks = {"db": SQLiteSink(tmp_path / "sink")}
    legacy = ms.reconcile_source(
        tmp_path / "ledger",
        S,
        (),
        proof(S, ROWS),
        sinks,
        apply=True,
        fenced=lambda: True,
    )
    assert legacy.outstanding
    other = replace(S, day="2026-01-03")
    r = tick(tmp_path, latest=lambda: other)
    assert r.partition_complete and not r.complete and r.outstanding == (S,)
    assert tick(tmp_path).complete


@pytest.mark.parametrize("use_daily", [True, False])
def test_stricter_job(tmp_path, use_daily):
    options = {}
    if use_daily:
        store = tmp_path / "daily"
        catchup.initialize(store, S.job, S.revision, S.day)
        options.update(
            store=store,
            approved_store=catchup.plan(store).store_id,
            approve_sql=lambda p: True,
        )
    assert tick(tmp_path, mode="producer", **options).complete
    other = replace(S, day="2026-01-03")
    r = tick(tmp_path, latest=lambda: other, as_of=other.day, **options)
    assert not r.complete and S in r.outstanding
    if use_daily:
        assert catchup.plan(store).blocked
    assert tick(tmp_path, **options).complete


def test_legacy_read_only(tmp_path):
    from remediator import daily

    store = tmp_path / "daily"
    catchup.initialize(store, S.job, S.revision, S.day)
    day = catchup.Source(S.day, S.day, 1, S.input_version, tuple(sorted(ROWS)))
    result = daily.run(
        store,
        tmp_path / "ledger",
        {"db": SQLiteSink(tmp_path / "sink")},
        approved_store=catchup.plan(store).store_id,
        deliveries=[daily.Delivery(day, proof(S, ROWS))],
        approve_sql=lambda p: True,
        authorize=lambda *_: True,
        fenced=lambda: True,
        budget=10,
    )
    assert result.complete
    original = {p: p.read_bytes() for p in tmp_path.iterdir()}
    assert tick(tmp_path, store=store, apply=False).complete
    assert (
        tick(
            tmp_path, store=store, apply=False, load=lambda s: view(s, ROWS[:-1])
        ).reason
        == "generation_conflict"
    )
    assert original == {p: p.read_bytes() for p in tmp_path.iterdir()}
