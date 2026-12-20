"""Recovery across legacy stores, authorization changes and stronger evidence."""

from dataclasses import replace

import pytest

from remediator import catchup as c
from remediator import daily as d
from remediator import daily_close as dc
from remediator import recollection as rc
from remediator import source as s
from remediator.multi_sink_local import SQLiteSink

a = s.Scope("j", "2026-01-01", "v1", "v", 1)
b = replace(a, day="2026-01-02")


def view(scope):
    rows = [("k", scope.generation)]
    evidence = s.capture(scope, rows, closed=True, complete=True)
    return rc.View(evidence, evidence, rc.Shipment(scope, rows), evidence)


@pytest.fixture
def case(tmp_path):
    root = tmp_path.resolve()
    store = root / "days"
    ledger = root / "ledger"
    sinks = {"db": SQLiteSink(root / "sink")}
    c.initialize(store, a.job, a.revision, a.day)
    auth = {
        "approved_store": c.plan(store).store_id,
        "authorize": lambda *args: True,
        "fenced": lambda: True,
        "approve_sql": lambda *args: True,
    }

    def tick(*scopes, **kwargs):
        opts = (
            auth
            | {
                "store": store,
                "as_of": max(x.day for x in scopes),
                "latest": lambda: scopes,
                "load": view,
                "policy": lambda x: True,
                "apply": True,
            }
            | kwargs
        )
        return dc.recover_day(ledger, sinks, **opts)

    return tick, store, ledger, sinks, auth


def test_denied_first_call_and_empty_sidecar(case):
    tick, store, *_ = case
    denied = tick(a, policy=lambda _: False, limits=rc.Limits(retries=0))
    assert denied.reason == "retries_exhausted"
    sidecar = store.with_name("days.recovery")
    assert not sidecar.exists()
    assert tick(a, apply=False).reason == "unregistered"
    sidecar.touch()
    assert tick(a, apply=False).reason == "unregistered"
    assert sidecar.stat().st_size == 0
    assert tick(a).complete


def test_transient_policy(case):
    tick, *_ = case
    approvals = iter((False, True))
    result = tick(
        a,
        policy=lambda _: next(approvals, True),
        limits=rc.Limits(retries=1, interval=0.001),
    )
    assert result.complete
    assert result.used["retries"] == 1


def test_staged_day_requires_current_permission(case):
    tick, store, *_ = case
    partial = tick(
        a,
        b,
        approve_sql=lambda _: False,
        limits=rc.Limits(retries=0),
        load=lambda scope: (
            view(scope) if scope == a else replace(view(scope), receipt=None)
        ),
    )
    assert not partial.complete and a in partial.outstanding
    denied = tick(b, policy=lambda scope: scope == b, limits=rc.Limits(retries=0))
    assert not denied.complete
    assert denied.reason == "retries_exhausted"
    assert not (store.parent / "sink").exists()
    assert tick(a, b).complete


@pytest.mark.parametrize("reverse", [True, False])
def test_legacy_day_must_be_revalidated(case, reverse):
    tick, store, ledger, sinks, auth = case
    old = c.Source(a.day, a.day, a.generation, a.input_version, (("k", 1),))
    assert d.run(
        store,
        ledger,
        sinks,
        deliveries=(d.Delivery(old, view(a).receipt),),
        budget=8,
        **auth,
    ).complete
    if reverse:
        assert tick(b, a).complete
    else:
        partial = tick(b)
        assert not partial.complete and a in partial.outstanding
        assert partial.reason != "failed_OperationalError"
        assert tick(a, b).complete


def test_read_only_upgrade_never_claims_partition_complete(case):
    tick, store, *_ = case
    assert tick(a, mode="producer").complete
    assert tick(b, mode="producer").complete

    def snapshot():
        return {f.name: f.read_bytes() for f in store.parent.iterdir() if f.is_file()}

    before = snapshot()
    preview = tick(b, mode="witness", apply=False)
    assert not preview.partition_complete and not preview.complete
    assert preview.reason != "failed_OperationalError"
    assert snapshot() == before
    assert tick(a, b, mode="witness").complete
    assert tick(b, mode="producer").reason == "witness_required"
