"""Check scheduled publication from actual customer-facing versions."""

import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest

from remediator import catchup, source
from remediator import multi_sink as ms
from remediator import recollection as rc
from remediator.daily_close import recover_day
from remediator.multi_sink_local import CsvSink, SQLiteSink

ONE = source.Scope("orders", "2026-01-01", "first", "r1", 1)
TWO = replace(ONE, day="2026-01-02", input_version="second")
FIX = replace(ONE, input_version="corrected", generation=2)


def load(scope):
    items = (("a", {ONE: 10, FIX: 12, TWO: 20}.get(scope, 1)),)
    proof = source.capture(scope, items, closed=True, complete=True)
    return rc.View(proof, proof, rc.Shipment(scope, items), proof)


@pytest.fixture
def book(tmp_path):
    store = tmp_path.resolve() / "store"
    catchup.initialize(store, "orders", "r1", ONE.day)
    return {
        "store": store,
        "ledger": tmp_path / "ledger",
        "sinks": {
            "sql": SQLiteSink(tmp_path / "db"),
            "csv": CsvSink(tmp_path / "csv"),
            "index": SQLiteSink(tmp_path / "index", search=True),
        },
        "apply": True,
        "approved_store": catchup.plan(store).store_id,
        "policy": lambda scope: True,
        "approve_sql": lambda plan: True,
        "authorize": lambda name, wanted: True,
        "fenced": lambda: True,
        "load": load,
        "limits": rc.Limits(interval=0.001),
    }


def tick(book, *scopes, **options):
    args = {"latest": lambda: scopes, "as_of": max(s.day for s in scopes)}
    return recover_day(**(book | args | options))


def stream(kind, date):
    return ms.digest([ms.encode(["orders", kind]), date])


def history(book, kind, date):
    with closing(sqlite3.connect(book["sinks"]["sql"].path)) as db:
        return db.execute(
            "SELECT value FROM ms_items WHERE stream=? ORDER BY generation",
            (stream(kind, date),),
        ).fetchall()


@pytest.mark.parametrize("batch", [(TWO, FIX), (FIX, TWO)])
def test_correction_in_same_tick_never_publishes_intermediate_total(book, batch):
    assert tick(book, ONE).complete
    result = tick(book, *batch)
    assert result.complete and not result.outstanding
    assert history(book, "rolling7", TWO.day) == [("32",)]
    assert history(book, "monthly", ONE.day) == [("10",), ("32",)]
    for sink in book["sinks"].values():
        assert sink.read(stream("rolling7", TWO.day)).rows == (("total", "32"),)
    replay = tick(book, *batch)
    assert replay.complete and replay.used.get("writes", 0) == 0
    assert tick(book, *batch, apply=False).complete


def test_bad_correction_holds_then_resumes_without_wrong_sum(book):
    assert tick(book, ONE).complete
    failed = tick(
        book,
        TWO,
        FIX,
        load=lambda s: replace(load(s), producer=None) if s == FIX else load(s),
    )
    assert not failed.complete and failed.used["writes"] == 1
    assert ("rolling7", TWO.day) in catchup.plan(book["store"]).blocked
    assert history(book, "rolling7", TWO.day) == []
    assert history(book, "monthly", ONE.day) == [("10",)]
    assert tick(book, FIX, as_of=TWO.day).complete
    assert history(book, "rolling7", TWO.day) == [("32",)]


def test_legacy_receipt_does_not_hide_corrupt_destination(book):
    assert tick(book, ONE).complete
    with closing(sqlite3.connect(book["sinks"]["sql"].path)) as db:
        db.execute(
            "UPDATE ms_items SET value='900' WHERE stream=?",
            (stream("rolling7", ONE.day),),
        )
        db.commit()
    for apply in (False, True):
        report = tick(book, ONE, apply=apply)
        assert not report.complete and not report.used.get("writes")
        assert history(book, "rolling7", ONE.day) == [("900",)]


def test_denial_and_restart_retain_successful_sinks(book):
    report = tick(book, ONE, authorize=lambda name, wanted: name != "index")
    assert not report.complete
    assert tick(book, ONE).complete
    assert history(book, "rolling7", ONE.day) == [("10",)]


def test_replay_sql_still_needs_live_destination_authorization(book):
    stream_id = stream("rolling7", ONE.day)
    sink = book["sinks"]["csv"]

    def deny_previous(name, wanted):
        return name != "csv" or wanted.stream != stream_id

    for scope in (ONE, TWO):
        r = tick(
            book, scope, authorize=deny_previous, policy=lambda s, cut=scope: s == cut
        )
        assert not r.complete and sink.read(stream_id) is None
        assert not catchup.plan(book["store"]).changes
    assert tick(book, TWO, policy=lambda s: s == TWO).complete
    assert sink.read(stream_id).rows == (("total", "10"),)
    assert history(book, "rolling7", ONE.day) == [("10",)]


def test_revoked_staging_permission_still_collects_new_deliveries(book):
    hold = rc.Limits(retries=0)
    assert not tick(book, ONE, approve_sql=lambda p: False, limits=hold).complete
    r = tick(book, TWO, policy=lambda s: s == TWO, limits=hold)
    assert not r.complete and not book["ledger"].exists()
    assert {s.day for s in catchup.plan(book["store"]).latest} == {ONE.day, TWO.day}
    assert tick(book, ONE, as_of=TWO.day).complete


def test_changed_head_prevents_any_publication(book):
    current = (ONE,)

    def replace_head(s):
        nonlocal current
        current = (FIX,)
        return load(s)

    report = tick(book, ONE, latest=lambda: current, load=replace_head)
    assert report.reason == "changed_generation"
    assert not book["ledger"].exists()
    assert tick(book, FIX).complete


def test_lost_fence_before_sql_commit(book):
    active = True

    def change(plan):
        nonlocal active
        active = False
        return True

    report = tick(book, ONE, approve_sql=change, fenced=lambda: active)
    assert not report.complete and not book["ledger"].exists()
    assert tick(book, ONE).complete


def test_shared_limits_and_early_reject(book):
    assert tick(book, ONE, FIX).reason == "invalid_manifest"
    assert tick(book, ONE, apply=False).reason == "unregistered"
    assert tick(book, ONE, TWO, limits=rc.Limits(reads=1)).reason == "reads_exhausted"
    assert not book["ledger"].exists()
    assert tick(book, ONE, TWO, limits=rc.Limits(writes=0)).reason == "writes_exhausted"
    assert tick(book, ONE, TWO).complete


def test_lazy_source_retried_under_same_limit(book):
    calls = []

    def intermittent(s):
        calls.append(s)

        def rows():
            if len(calls) == 1:
                raise TimeoutError
            yield from load(s).delivery.rows

        return replace(load(s), delivery=rc.Shipment(s, rows(), len(calls) > 2))

    result = tick(book, ONE, load=intermittent)
    assert result.complete and result.used["retries"] == 2


def test_missing_witness_blocks_publication_and_downgrade(book):
    result = tick(
        book, ONE, mode="witness", load=lambda s: replace(load(s), witness=None)
    )
    assert not result.complete and not book["ledger"].exists()
    assert tick(book, ONE).reason == "witness_required"
    assert tick(book, ONE, mode="witness").complete


def test_read_budget_verifies_live_physical_targets_over_month(book):
    for day in range(1, 31):
        scope = replace(ONE, day=f"2026-01-{day:02}", input_version=f"v{day}")
        r = tick(book, scope)
        assert r.complete, (day, r.reason, r.used)
        assert r.used["reads"] < 1000
    assert tick(book, scope, apply=False).complete


def test_off_calendar_gap_is_not_silently_skipped(book):
    r = tick(book, TWO)
    assert not r.complete and not r.result.published_through
    assert tick(book, ONE, as_of=TWO.day).complete
