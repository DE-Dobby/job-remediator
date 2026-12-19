import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from threading import Event
from unittest.mock import MagicMock

import pytest

from examples.dependency_recovery import (DAY, LOAD, NET, ORDER_DATA, ORDERS, OTHER, REFUND_DATA,
                                          REFUNDS, aggregate, experiment, registration)
from remediator import dependency_recovery as dr


@pytest.fixture
def batch(tmp_path, monkeypatch):
    args = registration(tmp_path.resolve(), time.time() - 1)
    alerts = []
    monkeypatch.setattr(dr.ledger, "connect", MagicMock())
    monkeypatch.setattr(dr.notify, "notify", lambda event, conn: alerts.append(event))
    monkeypatch.setattr(dr.rerun_guard, "finish", MagicMock())
    return args, alerts


@pytest.fixture
def local(batch, monkeypatch):
    monkeypatch.setattr(dr, "_authorize", lambda r, f, s: (r.decision_id, None))
    return batch


def ready(files):
    dr.publish(REFUNDS, files[REFUNDS], REFUND_DATA)
    dr.publish(ORDERS, files[ORDERS], ORDER_DATA)


@pytest.mark.parametrize("case", ["late", "failed", "timeout", "old", "partial"])
def test_measured(case):
    fixed, tick = [experiment(case, gate) for gate in (False, True)]
    assert fixed["correct"] == 1 and fixed["wasted"] == 4
    assert tick["correct"] == (3 if case == "late" else 1)
    assert tick["alerts"] == tick["held"] == tick["missing"]
    assert tick["wasted"] == tick["invalid"] == tick["duplicates"] == 0


@pytest.mark.parametrize("problem", ["day", "version", "past", "future", "partial", "conflict"])
def test_partial_readiness(local, problem):
    args, alerts = local
    files = args[-1]
    ready(files)
    src = files[ORDERS]
    record = json.loads(src.marker.read_text())
    if problem == "day":
        record[1] = "2025-12-31"
    if problem == "version":
        record[2] = "v1"
    if problem == "past":
        record[3] -= 100
    if problem == "future":
        record[3] += 100
    if problem == "partial":
        src.path.write_bytes(ORDER_DATA[:10])
    if problem == "conflict":
        record.append("failed")
    src.marker.write_text(json.dumps(record))
    result = dr.tick(*args)
    assert result[NET].state == result[LOAD].state == "waiting"
    assert result[OTHER].state == "done" and not alerts


def test_revalidate_at_dispatch(local, monkeypatch):
    args, alerts = local
    files = args[-1]
    ready(files)

    def change(retry, output, stack):
        files[ORDERS].path.write_bytes(b"changed")
        return 1, None

    monkeypatch.setattr(dr, "_authorize", change)
    assert dr.tick(*args)[NET].state == "held"
    assert not files[NET].path.exists() and not files[LOAD].path.exists()
    assert len(alerts) == 2


def test_persist_deadline(local):
    args, alerts = local
    journal, steps, jobs, files = args
    deadline = time.time() + 0.1
    dr.tick(journal, steps, {k: replace(r, deadline=deadline) for k, r in jobs.items()}, files)
    time.sleep(0.11)
    for _ in range(2):
        assert dr.tick(*args)[NET].state == "held"
    assert len(alerts) == 2 and "orders" in alerts[0].why and "deadline" in alerts[0].why


def test_race(local):
    args, alerts = local
    _, _, jobs, files = args
    ready(files)
    started, release = Event(), Event()
    calls = []

    def slow(inputs):
        calls.append(1)
        started.set()
        assert release.wait(5)
        return aggregate(inputs)

    jobs[NET] = replace(jobs[NET], transform=slow)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(dr.tick, *args)
        assert started.wait(5)
        second = dr.tick(*args)
        release.set()
        assert second[OTHER].state == "done" and second[LOAD].state == "waiting"
        assert first.result()[LOAD].state == "done"
    assert dr.tick(*args)[LOAD].state == "done"
    assert files[LOAD].path.read_bytes() == b"2026-01-01,1000\n"
    assert not alerts and calls == [1]
    files[NET].path.write_bytes(b"truncated")
    assert dr.tick(*args)[LOAD].state == "held"


def test_process_death_after_write(local):
    args, alerts = local
    journal, _, _, files = args
    ready(files)
    script = """
import os, sys
from pathlib import Path
from examples.dependency_recovery import registration, NET, dr
from dataclasses import replace
args = registration(Path(sys.argv[1]), float(sys.argv[2]))
def crash(inputs):
    args[-1][NET].path.write_bytes(b'partial')
    os._exit(17)
args[2][NET] = replace(args[2][NET], transform=crash)
dr._authorize = lambda *a: (1, None)
dr.tick(*args)
"""
    assert subprocess.run([sys.executable, "-c", script, str(journal.parent),
                           str(files[NET].since)]).returncode == 17
    for _ in range(2):
        assert dr.tick(*args)[NET].state == "held"
    assert len(alerts) == 2 and files[NET].path.read_bytes() == b"partial"
    assert not files[LOAD].path.exists()


def test_plan_cannot_remove_input(local):
    args, _ = local
    args[1][0]["requires"].pop()
    with pytest.raises(ValueError):
        dr.tick(*args)


@pytest.mark.parametrize("block", ["observe", "escalate", "external", "unsafe", "started", "cap",
                                   "command", "pause", "budget", "moved", "delay", "due", "allow"])
def test_standard_dispatch(batch, monkeypatch, block):
    args, alerts = batch
    _, _, jobs, files = args
    ready(files)
    rows = {}
    for k, r in jobs.items():
        output = dict(kind="path", identifier=str(files[k].path), write_mode="overwrite_partition",
                      rerun_safe="yes", external_writes="unsafe" if block == "external" else "none")
        if block == "command":
            output["commit_check"] = "external"
        rows[r.decision_id] = dict(vars(r.run), job_id=r.decision_id, job_run_id=1,
                                   env=dr.config.ENV, state="FAILED", current_attempt=True,
                                   action="escalate" if block == "escalate" else "retry",
                                   mode="observe" if block == "observe" else "shadow",
                                   rerun_refused=None, rerun_safe="no" if block == "unsafe" else "yes",
                                   error_code="network_transient", due=block != "delay",
                                   previous_writes={"state": "started"} if block == "started" else {},
                                   rerun_evidence=None, output_snapshot=[output])
    if block in ("delay", "due"):
        for i, row in rows.items():
            row.update(action="retry_after", failure_id=i, error_code="freshness_not_met")
        monkeypatch.setattr(dr.ledger, "get_decision", lambda c, i: dict(decision_id=i, delay_s=900))
    monkeypatch.setattr(dr.dispatch, "decision", lambda conn, i: rows[i])
    monkeypatch.setattr(dr.dispatch, "evidence", lambda *a: (True, "reviewed"))
    monkeypatch.setattr(dr.ledger, "asis_retries", lambda *a: 100 if block == "cap" else 0)
    monkeypatch.setattr(dr.ledger, "job_outputs", lambda c, i, at: rows[i]["output_snapshot"])
    monkeypatch.setattr(dr.ledger, "now", lambda conn: datetime.now(timezone.utc))
    monkeypatch.setattr(dr.ledger, "ensure_run", MagicMock())
    monkeypatch.setattr(dr.ledger, "claim_rerun", MagicMock(return_value=dict(claimed=True, claim_id=1)))
    monkeypatch.setattr(dr.config, "BUDGET_RERUNS_PER_HOUR", 1)
    monkeypatch.setattr(dr.ledger, "govern_snapshot", lambda *a, **kw: dict(
        pauses=[dict(scope="global", source="user")] if block == "pause" else [],
        failing_jobs=0, reruns=dict(global_hour=int(block == "budget"), global_day=0,
                                    dag_hour=0, dag_day=0)))
    monkeypatch.setattr(dr.dispatch.airflow_api, "task_instance", lambda dag, run, task, index: dict(
        dag_id=dag, dag_run_id=run, task_id=task, map_index=index, state="failed",
        try_number=2 if block == "moved" else 1))
    results = dr.tick(*args)
    if block in ("allow", "due"):
        assert results[LOAD].state == "done", results
        assert files[LOAD].path.read_bytes() == (DAY + ",1000\n").encode()
    else:
        assert results[NET].state == ("waiting" if block == "delay" else "held")
        assert not files[NET].path.exists() and not dr.ledger.claim_rerun.called


def test_arrives_within_retry_budget():
    fixed, gated = [experiment("early", mode) for mode in (False, True)]
    assert fixed["correct"] == gated["correct"] == 3
    assert fixed["load_tick"] == gated["load_tick"] == 1
    assert fixed["other_tick"] == gated["other_tick"] == 0
    assert fixed["retries"] == 2 and gated["retries"] == 0


def test_restart_after_waiting(local):
    args, alerts = local
    journal, _, _, files = args
    dr.publish(REFUNDS, files[REFUNDS], REFUND_DATA)
    script = """
import sys
from pathlib import Path
from examples.dependency_recovery import registration, NET, OTHER, dr
args = registration(Path(sys.argv[1]), float(sys.argv[2]))
dr._authorize = lambda *a: (1, None)
dr.rerun_guard.finish = lambda *a: None
states = dr.tick(*args)
assert states[NET].state == 'waiting' and states[OTHER].state == 'done'
"""
    subprocess.run([sys.executable, "-c", script, str(journal.parent),
                    str(files[NET].since)], check=True)
    dr.publish(ORDERS, files[ORDERS], ORDER_DATA)
    for _ in range(3):
        assert dr.tick(*args)[LOAD].state == "done"
    assert dr.rerun_guard.finish.call_count == 2 and not alerts


def test_unconfirmed_publication(local, monkeypatch):
    args, alerts = local
    files = args[-1]
    ready(files)
    publish = dr.publish

    def interrupted(key, file, data):
        if key == NET:
            file.path.write_bytes(data)
        else:
            publish(key, file, data)

    monkeypatch.setattr(dr, "publish", interrupted)
    for _ in range(2):
        states = dr.tick(*args)
        assert states[NET].state == states[LOAD].state == "held"
    assert not files[LOAD].path.exists() and len(alerts) == 2
