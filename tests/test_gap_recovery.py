from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date, datetime, timedelta
from threading import Event
from unittest.mock import MagicMock, Mock

import pytest

from examples.gap_recovery import WINDOW, ZONE, batch, experiment, simulated
from remediator import dependency_recovery as dr, gap_recovery as gaps

DAY = date(2026, 1, 10)


def run(slot, probe, **kwargs):
    return gaps.reconcile([slot], probe, **(WINDOW | dict(execute=True) | kwargs))[0]


def test_full_replay(tmp_path):
    repaired = experiment(tmp_path.resolve())
    assert [r.key[1][-2:] for r in repaired] == ["04", "07", "29"]
    assert [r.action for r in repaired] == ["recompute", "recollect", "recompute"]
    spec = dict(timezone=ZONE.key, day_start="00:00", available_from="2026-01-01",
                as_of="2026-01-31", jobs={
                    "sales": dict(grain="day", depends_on={}),
                    "daily": dict(grain="day", depends_on=dict(sales="same")),
                    "weekly": dict(grain="day", depends_on=dict(daily=dict(rolling=3))),
                    "month": dict(grain="month", depends_on=dict(daily="month"))})
    plan = gaps.impact(spec, "sales", repaired)
    assert plan["status"] == "planned"
    assert len(plan["steps"]) == 9
    assert all(s["causes"] for s in plan["steps"])


@pytest.mark.parametrize("state", ["empty", "pending", "staging", "duplicate", "uncertain",
                                   "changed", "unknown", "conflict"])
def test_no_speculation(tmp_path, state):
    slot, probe, _ = batch(tmp_path.resolve(), DAY)
    record = probe(slot.key)
    if state in ("empty", "pending"):
        record = replace(record, supply=state)
    elif state == "changed":
        record = replace(record, version="v2")
    elif state == "unknown":
        record = Mock(side_effect=OSError())
    elif state == "conflict":
        dr.publish(slot.key, slot.output, b"partial")
        record = probe(slot.key)
    else:
        record = replace(record, publication=state)
    with simulated():
        assert run(slot, record if state == "unknown" else lambda _: record).state == state
        dr._authorize.assert_not_called()


def test_grace_scope_and_arrival(tmp_path):
    slot, probe, _ = batch(tmp_path.resolve(), DAY)
    boundary = slot.close + WINDOW["grace"]
    assert run(slot, Mock(), now=boundary - timedelta(seconds=1)).state == "waiting"
    assert not gaps.reconcile([slot], Mock(), **(WINDOW | dict(end=DAY - timedelta(days=1))))
    assert run(slot, probe, now=boundary, execute=False).state == "gap"
    assert run(slot, probe, limit=0).state == "deferred"
    assert run(replace(slot, retry=None), probe).state == "held"
    with simulated():
        assert run(slot, lambda k: replace(probe(k), supply="pending")).state == "pending"
        assert run(slot, probe, now=boundary).state == "done"
        assert run(slot, probe).state == "complete"
        dr._authorize.assert_called_once()


def test_hourly_partial_day(tmp_path):
    slot, probe, expected = batch(tmp_path.resolve(), DAY, fetch=True)
    slots, records = [], {}
    for hour in (0, 2, 3):
        at = datetime(2026, 1, 10, hour, tzinfo=ZONE)
        part = at.isoformat(timespec="minutes")
        key = ("raw", part)
        output = replace(slot.output, path=tmp_path.resolve() / str(hour))
        retry = replace(slot.retry, decision_id=hour + 1,
                        run=replace(slot.retry.run, run_key=part))
        slots.append(replace(slot, key=key, close=at + timedelta(hours=1),
                             source=("archive", part), output=output, retry=retry))
        records[key] = replace(probe(key), key=key, source=("archive", part))
        if hour != 2:
            dr.publish(key, output, expected)

    def inventory(key):
        output = next(s.output for s in slots if s.key == key)
        return replace(records[key], publication="committed" if output.marker.exists() else "absent")

    with simulated():
        results = gaps.reconcile(slots, inventory, execute=True, **WINDOW)
        assert [r.state for r in results] == ["complete", "done", "complete"]
        dr._authorize.assert_called_once()
    with pytest.raises(ValueError):
        gaps.reconcile(slots, inventory, **(WINDOW | dict(timezone="UTC")))


def test_oldest_first_and_year_boundary(tmp_path):
    rows = [batch(tmp_path.resolve(), d) for d in (date(2026, 1, 1), date(2025, 12, 31))]
    probes = {s.key: p for s, p, _ in rows}
    options = WINDOW | dict(start=date(2025, 12, 31), limit=1)
    with simulated():
        findings = gaps.reconcile([s for s, _, _ in rows], lambda k: probes[k](k),
                                  execute=True, **options)
    assert [(r.key[1], r.state) for r in findings] == [
        ("2025-12-31", "done"), ("2026-01-01", "deferred")]


@pytest.mark.parametrize("case", ["partial", "version", "wrong", "stop", "filled", "claim",
                                  "unapproved", "crash", "stale_inventory"])
def test_fences(tmp_path, case):
    slot, probe, expected = batch(tmp_path.resolve(), DAY)
    initial = probe(slot.key)

    def transform(inputs):
        if case == "version":
            slot.retained.path.write_bytes(b"42")
        if case == "filled":
            dr.publish(slot.key, slot.output, expected)
        if case == "crash":
            raise RuntimeError
        return b"wrong" if case == "wrong" else expected

    slot = replace(slot, retry=replace(slot.retry, transform=transform))
    with simulated():
        if case == "partial":
            slot.output.path.write_bytes(b"interrupted")
            assert run(slot, probe).state == "uncertain"
            return
        if case == "stop":
            dr.dispatch.check.side_effect = [(True, ""), (False, "paused")]
        if case == "claim":
            dr._authorize.side_effect = lambda *args: (None, dr.Result("held", "claimed"))
        if case == "unapproved":
            dr.dispatch.decision.return_value["mode"] = "suggest"
        result = run(slot, (lambda _: initial) if case == "stale_inventory" else probe)
        assert result.state == "held"
        assert slot.output.path.exists() == (case in ("filled", "stale_inventory"))
        if case == "filled":
            assert run(slot, probe).state == "complete"


def test_two_writers(tmp_path):
    slot, probe, expected = batch(tmp_path.resolve(), DAY)
    started, resume = Event(), Event()

    def transform(inputs):
        started.set()
        assert resume.wait(5)
        return expected

    slot = replace(slot, retry=replace(slot.retry, transform=transform))
    with simulated(), ThreadPoolExecutor(2) as pool:
        # Simulate even a broken claim service granting both writers.
        first = pool.submit(run, slot, probe)
        assert started.wait(5)
        second = pool.submit(run, slot, probe)
        resume.set()
        states = [first.result().state, second.result().state]
        assert states.count("done") == 1
        assert run(slot, probe).state == "complete"


@pytest.mark.parametrize("block", ["none", "pause", "budget", "stale", "claimed"])
def test_dispatch_boundary(tmp_path, monkeypatch, block):
    slot, probe, _ = batch(tmp_path.resolve(), DAY)
    retry = slot.retry
    output = dict(kind="path", identifier=str(slot.output.path), write_mode="overwrite_partition",
                  rerun_safe="yes", external_writes="none")
    row = dict(vars(retry.run), job_id=1, job_run_id=1, env=dr.config.ENV, state="FAILED",
               current_attempt=True, action="retry", mode="auto", rerun_refused=None,
               rerun_safe="yes", error_code="network_transient", due=True, previous_writes={},
               rerun_evidence=None, output_snapshot=[output])
    monkeypatch.setattr(dr.ledger, "connect", MagicMock())
    monkeypatch.setattr(dr.dispatch, "decision", Mock(return_value=row))
    monkeypatch.setattr(dr.dispatch, "evidence", Mock(return_value=(True, "")))
    monkeypatch.setattr(dr.ledger, "asis_retries", Mock(return_value=0))
    monkeypatch.setattr(dr.ledger, "job_outputs", Mock(return_value=[output]))
    monkeypatch.setattr(dr.ledger, "now", Mock(return_value=WINDOW["now"]))
    monkeypatch.setattr(dr.ledger, "ensure_run", Mock())
    monkeypatch.setattr(dr.ledger, "claim_rerun", Mock(return_value=dict(
        claimed=block != "claimed", claim_id=1, existing=dict(state="claimed", via="side_judge",
        claimed_by="test", claimed_at=WINDOW["now"], detail=""))))
    monkeypatch.setattr(dr.ledger, "finish_claim", Mock())
    monkeypatch.setattr(dr.config, "BUDGET_RERUNS_PER_HOUR", 1)
    monkeypatch.setattr(dr.ledger, "govern_snapshot", lambda *a, **kw: dict(
        pauses=[dict(scope="global", source="user")] if block == "pause" else [],
        failing_jobs=0, reruns=dict(global_hour=int(block == "budget"), global_day=0,
                                    dag_hour=0, dag_day=0)))
    monkeypatch.setattr(dr.dispatch.airflow_api, "task_instance", lambda dag, run, task, index: dict(
        dag_id=dag, dag_run_id=run, task_id=task, map_index=index, state="failed",
        try_number=2 if block == "stale" else 1))
    result = run(slot, probe)
    assert result.state == ("done" if block == "none" else "held"), result
    assert slot.output.path.exists() == (block == "none")
