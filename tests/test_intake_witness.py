"""Independent closes upstream of the receipt ledger."""

from dataclasses import replace

import pytest

from remediator import catchup, multi_sink, source
from remediator.multi_sink_local import SQLiteSink
from remediator.recollection import Limits, Shipment, View, recover

CUT = source.Scope("orders", "2026-01-02", "closed-1", "v1", 1)
ROWS = (("a", 1), ("b", 2), ("c", 3), ("d", 4))


def capture(rows=ROWS, cut=CUT):
    return source.capture(cut, rows, closed=True, complete=True)


def complete(cut):
    seal = capture(ROWS, cut)
    return View(seal, seal, Shipment(cut, ROWS), seal)


def gaps(rows=ROWS[:-1]):
    partial = capture(rows)
    return View(partial, partial, Shipment(CUT, rows), capture())


def tick(root, **options):
    args = {
        "mode": "witness",
        "apply": True,
        "latest": lambda: CUT,
        "load": complete,
        "fenced": lambda: True,
        "policy": lambda cut: True,
        "authorize": lambda name, snap: True,
        "limits": Limits(retries=0),
    }
    return recover(
        root / "ledger", {"db": SQLiteSink(root / "out")}, **(args | options)
    )


def saved(root):
    return SQLiteSink(root / "out").read(multi_sink.digest([CUT.job, CUT.day]))


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("rows", [ROWS[:-1], ()])
def test_shared_gap_and_total_loss(tmp_path, rows, full):
    view = gaps(rows)
    held = tick(tmp_path, load=lambda cut: view)
    assert held.reason == "awaiting_supply" and held.outstanding == (CUT,)
    assert held.audits[0].end_to_end.ok
    assert held.witness_checks[0].missing == len(ROWS) - len(rows)
    assert not saved(tmp_path)
    expected = tuple(sorted(source.fingerprint(k) for k, _ in ROWS[len(rows) :]))
    requests = []

    def supply(cut, keys):
        requests.append(keys)
        return Shipment(cut, ROWS if full else ROWS[len(rows) :])

    for retry in (False, True):
        result = tick(tmp_path, load=lambda cut: view, supply=supply, full=full)
        assert result.complete and result.verified.ok
        assert requests[-1] == (None if full else expected)
        assert result.used.get("writes", 0) == (0 if retry else 1)
        assert saved(tmp_path).rows == tuple((k, str(v)) for k, v in ROWS)


def test_split_locations(tmp_path):
    v = View(capture(ROWS[:3]), capture(ROWS[:2]), Shipment(CUT, ROWS[:1]), capture())
    r = tick(tmp_path, load=lambda s: v, supply=lambda s, keys: Shipment(s, ROWS[1:]))
    assert r.complete
    assert r.witness_checks[0].missing == 1
    assert r.audits[0].origin.missing == r.audits[0].transit.missing == 1
    assert r.audits[0].end_to_end.missing == 2


@pytest.mark.parametrize("field", ["witness", "receipt", "producer"])
@pytest.mark.parametrize(
    "bad",
    [
        None,
        replace(capture(), seal="tampered"),
        replace(capture(), closed=False),
        replace(capture(), complete=False),
        capture(ROWS, replace(CUT, input_version="v0")),
        capture(ROWS, replace(CUT, job="another")),
        capture(ROWS + ROWS),
        capture((("a", "1"),) + ROWS[1:]),
        capture((("x", 1),) + ROWS[1:]),
    ],
)
def test_all_closes_required(tmp_path, field, bad):
    v = replace(complete(CUT), **{field: bad})
    requests = []
    r = tick(tmp_path, load=lambda s: v, supply=lambda *args: requests.append(args))
    assert not r.complete and not r.reason.startswith("failed_")
    assert not requests and saved(tmp_path) is None


def test_closed_empty(tmp_path):
    v = replace(gaps(()), witness=capture(()))
    r = tick(tmp_path, load=lambda s: v)
    assert r.complete and r.witness_checks[0].reason == "empty"
    assert saved(tmp_path).rows == ()


def test_mismatched_archive_and_revocation(tmp_path):
    def lost(cut):
        return gaps()

    r = tick(tmp_path, load=lost, supply=lambda s, k: Shipment(s, (("d", "4"),)))
    assert r.reason == "supply_changed"
    approved = True

    def supply(cut, keys):
        nonlocal approved
        approved = False
        return Shipment(cut, ROWS[-1:])

    r = tick(tmp_path, load=lost, supply=supply, policy=lambda s: approved)
    assert not r.complete and not saved(tmp_path)
    r = tick(tmp_path, load=lost, supply=supply, authorize=lambda *args: False)
    assert not r.complete and not saved(tmp_path)
    assert tick(tmp_path, load=lost, supply=supply).complete


def test_read_only_and_pin_on_failure(tmp_path):
    def load(cut):
        return replace(complete(cut), witness=None)

    requests = []
    r = tick(
        tmp_path,
        load=lambda s: gaps(),
        apply=False,
        supply=lambda *args: requests.append(args),
    )
    assert not r.complete and not requests and not list(tmp_path.iterdir())
    assert tick(tmp_path, load=load).reason == "witness_no_evidence"
    for mode in ("producer", "intake"):
        for write in (True, False):
            assert tick(tmp_path, mode=mode, apply=write).reason == "witness_required"
    assert not saved(tmp_path)
    assert tick(tmp_path).complete
    assert tick(tmp_path, apply=False).complete


def test_receipt_immutability(tmp_path):
    v = replace(gaps(), producer=capture(()), delivery=Shipment(CUT, ()))
    assert tick(tmp_path, load=lambda s: v).reason == "awaiting_supply"
    changed = replace(v, receipt=capture(ROWS[:2]))
    assert tick(tmp_path, load=lambda s: changed).reason == "receipt_conflict"
    assert not saved(tmp_path)


@pytest.mark.parametrize("legacy", ["intake", "producer"])
@pytest.mark.parametrize("use_daily", [True, False])
def test_upgrade_requires_rechecking_history(tmp_path, legacy, use_daily):
    options = {}
    if use_daily:
        store = tmp_path / "store"
        catchup.initialize(store, CUT.job, CUT.revision, CUT.day)
        options.update(
            store=store,
            approved_store=catchup.plan(store).store_id,
            approve_sql=lambda plan: True,
        )
    assert tick(tmp_path, mode=legacy, **options).complete
    later = replace(CUT, day="2026-01-03")
    r = tick(tmp_path, latest=lambda: later, as_of=later.day, **options)
    assert not r.complete and CUT in r.outstanding
    if use_daily:
        assert catchup.plan(store).blocked
    assert tick(tmp_path, mode=legacy, **options).reason == "witness_required"
    assert tick(tmp_path, **options).complete


def test_no_signal_and_revalidation_of_already_published_generation(tmp_path):
    def load(cut):
        return gaps()

    r = tick(tmp_path, load=load, mode="intake")
    assert r.complete and not r.witness_checks
    before = saved(tmp_path)
    r = tick(tmp_path, load=load)
    assert not r.complete and r.witness_checks[0].missing == 1
    assert r.reason == "generation_conflict"
    assert saved(tmp_path) == before


def test_witness_example(tmp_path):
    from remediator.intake_witness_example import example

    result, saved_rows = example(tmp_path)
    assert result.witness_checks[0].missing == 1
    assert saved_rows.rows == (("first", "10"), ("second", "20"))


def test_previously_verified_receipt_stays_bound(tmp_path):
    # The receipt contained a row that the producer already lacked. An upgrade
    # must not silently move that loss from storage to intake.
    lost = gaps()
    prior = replace(lost, receipt=capture())
    r = tick(
        tmp_path,
        mode="intake",
        load=lambda s: prior,
        supply=lambda s, k: Shipment(s, ROWS[-1:]),
    )
    assert r.complete
    r = tick(tmp_path, load=lambda s: lost)
    assert r.reason == "receipt_conflict"
    assert tick(
        tmp_path, load=lambda s: prior, supply=lambda s, k: Shipment(s, ROWS[-1:])
    ).complete
