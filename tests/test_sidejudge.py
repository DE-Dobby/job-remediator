"""The side judge (sidejudge.py): a failure queued by the task is judged, its attempt
stopped and the task re-run, outside the task. The database part is skipped unless
REMEDIATOR_TEST_DSN is set (see test_ledger_db.py)."""
import datetime
import os

import pytest

from remediator import core, sidejudge
from remediator.jobtypes import airflow_api
from tests.test_flow_db import db  # noqa: F401 - the migrated schema fixture

ROW = {"queue_id": 7, "scheduler": "airflow:local", "workflow_id": "spark_orders",
       "task_id": "run", "job": "orders", "job_type": "spark", "run_key": "r1",
       "map_index": -1, "try_number": 1, "generation": 0, "interval_start": None,
       "interval_end": None, "signal": None, "state": "pending", "tries": 0,
       "decision_id": None, "action": None}


@pytest.fixture
def side(monkeypatch):
    """core.judge and core.stop_unit replaced; returns what they and rerun were asked."""
    seen = {"judged": [], "stopped": [], "rerun": []}
    state = {"decision": core.Decision(True, "retrying with the adjustment",
                                       applied={"executor.memory": "1g"}, decision_id=11),
             "stop": None, "judge": None, "rerun": None}

    def judge(run, log, record_only, signal):
        seen["judged"].append((run, record_only, signal))
        if state["judge"]:
            raise state["judge"]
        return state["decision"]

    def stop_unit(run, log):
        seen["stopped"].append(run)
        if state["stop"]:
            raise state["stop"]

    def rerun(run):
        seen["rerun"].append(run)
        if state["rerun"]:
            raise state["rerun"]
        return "re-run: cleared 1 task instance(s) in Airflow"

    monkeypatch.setattr(core, "judge", judge)
    monkeypatch.setattr(core, "stop_unit", stop_unit)
    state["paused"], state["ended"] = None, []
    monkeypatch.setattr(sidejudge, "_begin",
                        lambda run, decision_id, *args: (7, None) if not state["paused"]
                        else (None, state["paused"]))
    monkeypatch.setattr(sidejudge, "_end", lambda claim, st, detail="": state["ended"].append(
        (claim, st)))
    return {"seen": seen, "state": state,
            "work": lambda row=ROW, apply=True: sidejudge.work(dict(row), apply, lambda m: None,
                                                               rerun)}


def test_a_queued_failure_is_judged_stopped_and_re_run(side):
    upd = side["work"]()
    assert upd["state"] == "done" and upd["applied"].startswith("re-run")
    assert (upd["decision_id"], upd["action"]) == (11, "adjust")
    run = side["seen"]["judged"][0][0]
    assert (run.job, run.run_key, run.attempt, run.workflow_id, run.task_id) == (
        "orders", "r1", 1, "spark_orders", "run")
    assert side["seen"]["stopped"] == [run] and side["seen"]["rerun"] == [run]


def test_a_pause_set_after_the_decision_stops_the_re_run(side):
    side["state"]["paused"] = "paused (global): incident"
    upd = side["work"]()
    assert upd["state"] == "done" and upd["applied"] == "not re-run: paused (global): incident"
    assert side["seen"]["rerun"] == []
    assert side["state"]["ended"] == []                # nothing was claimed


def test_a_claimed_re_run_is_written_down_as_done_or_to_be_retried(side):
    side["work"]()
    assert side["state"]["ended"] == [(7, "done")]
    side["state"]["ended"].clear()
    side["state"]["rerun"] = airflow_api.AirflowApiError("HTTP 503")
    upd = side["work"]()
    assert upd["state"] == "judged" and side["state"]["ended"] == [(7, "refused")]


def test_an_escalation_is_left_failed(side):
    side["state"]["decision"] = core.Decision(False, "reached the maximum of 3 attempts")
    upd = side["work"]()
    assert upd["state"] == "done" and upd["applied"] == "escalated: reached the maximum of 3 attempts"
    assert side["seen"]["rerun"] == []


def test_retry_after_waits_for_its_delay(side):
    side["state"]["decision"] = core.Decision(True, "retrying as-is after 300s",
                                              action="retry_after", delay_s=300, decision_id=12)
    before = datetime.datetime.now(datetime.timezone.utc)
    upd = side["work"]()
    assert upd["state"] == "judged" and side["seen"]["rerun"] == []
    assert upd["not_before"] >= before + datetime.timedelta(seconds=300)
    # once due, only the re-run is left: nothing is judged or stopped again
    upd = side["work"]({**ROW, **upd, "tries": 0})
    assert upd["state"] == "done" and len(side["seen"]["judged"]) == 1
    assert len(side["seen"]["rerun"]) == 1


def test_observe_records_and_re_runs_nothing(side):
    upd = side["work"](apply=False)
    assert side["seen"]["judged"][0][1] is True            # record_only
    assert upd["state"] == "done" and upd["applied"].startswith("recorded only")
    assert side["seen"]["rerun"] == []


def test_a_job_that_could_not_be_stopped_is_not_re_run_next_to_itself(side):
    side["state"]["stop"] = RuntimeError("403 Forbidden")
    upd = side["work"]({**ROW, "signal": "timeout"})
    assert side["seen"]["judged"][0][2] == "timeout"
    assert upd["state"] == "done" and "could not be stopped" in upd["applied"]
    assert side["seen"]["rerun"] == []


def test_a_judgment_that_raised_is_tried_later_then_given_up(side, monkeypatch):
    side["state"]["judge"] = core.SourceUnavailable("cluster did not answer")
    upd = side["work"]()
    assert "state" not in upd and upd["tries"] == 1 and "did not answer" in upd["last_error"]
    assert upd["not_before"] > datetime.datetime.now(datetime.timezone.utc)
    monkeypatch.setattr(sidejudge.config, "SIDE_JUDGE_MAX_TRIES", 3)
    upd = side["work"]({**ROW, "tries": 2})
    assert upd["state"] == "done" and upd["applied"] == "given up after 3 tries"


def test_a_re_run_the_scheduler_refused_is_asked_again(side):
    side["state"]["rerun"] = airflow_api.AirflowApiError("HTTP 403")
    upd = side["work"]()
    assert upd["state"] == "judged" and upd["tries"] == 1 and "403" in upd["last_error"]


def test_backoff_doubles_up_to_an_hour():
    assert [sidejudge.backoff_s(t) for t in (1, 2, 3, 8, 20)] == [30, 60, 120, 3600, 3600]


def test_only_airflow_is_asked_to_re_run():
    run = sidejudge.run_of({**ROW, "scheduler": "manual"})
    assert sidejudge.rerun(run).startswith("not re-run")


def test_clear_task_asks_for_the_one_failed_task_instance(monkeypatch):
    asked = []
    monkeypatch.setattr(airflow_api, "post",
                        lambda path, body: asked.append((path, body)) or {"task_instances": [{}]})
    run = sidejudge.run_of({**ROW, "map_index": 3})
    assert sidejudge.rerun(run) == "re-run: cleared 1 task instance(s) in Airflow"
    (path, body), = asked
    assert path == "/api/v2/dags/spark_orders/clearTaskInstances"
    assert body["dag_run_id"] == "r1" and body["task_ids"] == [["run", 3]]
    assert body["dry_run"] is False and body["only_failed"] is True


# ---------------------------------------------------------------- the Airflow adapter

def test_the_async_policy_queues_the_failure_and_fails_at_once(monkeypatch):
    pytest.importorskip("airflow.sdk")
    import types

    from airflow.sdk import RetryAction
    from airflow.sdk.exceptions import AirflowTaskTimeout

    from remediator.adapters import airflow as adapter

    queued = []
    monkeypatch.setattr(sidejudge, "enqueue", lambda run, signal: queued.append((run, signal)) or 5)
    monkeypatch.setattr(core, "judge", lambda *a, **k: pytest.fail("judged in the task"))
    ctx = {"run_id": "r1", "ti": types.SimpleNamespace(try_number=2, dag_id="spark_orders",
                                                         task_id="run", map_index=-1)}
    out = adapter.Remediate("orders", mode="async").evaluate(AirflowTaskTimeout(), 2, 3, ctx)
    assert out.action == RetryAction.FAIL and "queue_id=5" in out.reason
    assert queued[0][0].attempt == 2 and queued[0][1] == "timeout"

    monkeypatch.setattr(adapter.config, "JUDGE_MODE", "async")      # from the setting too
    adapter.Remediate("orders").evaluate(RuntimeError("x"), 2, 3, ctx)
    assert len(queued) == 2


def _queue_down(monkeypatch):
    import types

    def down(run, signal):
        raise RuntimeError("ledger down")
    monkeypatch.setattr(sidejudge, "enqueue", down)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: None)
    return {"run_id": "r1", "ti": types.SimpleNamespace(try_number=1, dag_id="d", task_id="t",
                                                          map_index=-1)}


def test_a_failure_that_cannot_be_queued_is_held_by_default(monkeypatch):
    """No judgment, no re-run: the task fails instead of Airflow's own retry starting."""
    pytest.importorskip("airflow.sdk")
    from airflow.sdk import RetryAction

    from remediator.adapters import airflow as adapter

    monkeypatch.setattr(adapter.config, "RERUN_UNKNOWN", "escalate")
    ctx = _queue_down(monkeypatch)
    out = adapter.Remediate("orders", mode="async").evaluate(RuntimeError("x"), 1, 3, ctx)
    assert out.action == RetryAction.FAIL and "ledger down" in out.reason
    with pytest.raises(ValueError):
        adapter.Remediate("orders", mode="later")


def test_a_failure_that_cannot_be_queued_is_left_to_airflow_when_re_runs_are_allowed(
        monkeypatch):
    pytest.importorskip("airflow.sdk")

    from remediator.adapters import airflow as adapter

    monkeypatch.setattr(adapter.config, "RERUN_UNKNOWN", "allow")
    ctx = _queue_down(monkeypatch)
    with pytest.raises(RuntimeError, match="ledger down"):
        adapter.Remediate("orders", mode="async").evaluate(RuntimeError("x"), 1, 3, ctx)


# ---------------------------------------------------------------- against a Postgres

PARTITIONS = "conf.spark.sql.shuffle.partitions"
needs_db = pytest.mark.skipif(not os.environ.get("REMEDIATOR_TEST_DSN"),
                              reason="REMEDIATOR_TEST_DSN is not set")


@needs_db
def test_queued_judged_and_re_run_against_the_ledger(db, evidence, monkeypatch):
    from remediator import jobtypes
    from tests.conftest import FixtureJobType

    jt = FixtureJobType(evidence, {1: "partitions_8", 2: None})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = core.RunIdentity("partitions_8", "monday", 1, scheduler="airflow:test",
                           workflow_id="spark_partitions_8", task_id="run")
    jt.submit(run, core.overrides_for(run, log=lambda m: None))
    core.record_attempt(run, {}, False, log=lambda m: None)

    monkeypatch.setattr(sidejudge.config, "SCHEDULER", run.scheduler)
    sidejudge.ledger.sync_outputs(db["conn"], [
        dict(scheduler=run.scheduler, workflow_id=run.workflow_id, task_id=run.task_id,
             external_writes="none",
             outputs=[dict(kind="path", identifier="local/out", rerun_safe="yes")])])
    qid = sidejudge.enqueue(run, None)
    assert sidejudge.enqueue(run, None) == qid                # queued once
    reruns = []
    monkeypatch.setattr(airflow_api, "task_instance",
                        lambda *a: {"state": "failed", "try_number": 1, "map_index": -1,
                                    "dag_id": run.workflow_id, "task_id": run.task_id,
                                    "dag_run_id": run.run_key})
    done = sidejudge.run_once(log=lambda m: None, rerun=lambda r: reruns.append(r) or "re-run")
    assert [(d["queue_id"], d["state"], d["action"], d["applied"]) for d in done] == [
        (qid, "done", "adjust", "re-run")]
    assert reruns == [run]
    assert sidejudge.run_once(log=lambda m: None) == []        # nothing left
    # the next try, started by the clear, reads the override as any try does
    nxt = core.RunIdentity("partitions_8", "monday", 2, scheduler="airflow:test",
                           workflow_id="spark_partitions_8", task_id="run")
    assert core.overrides_for(nxt, log=lambda m: None) == {PARTITIONS: "200"}
    [(state, decision_id)] = db["q"]("SELECT state, decision_id FROM judge_queue")
    assert state == "done" and decision_id
    assert db["q"]("SELECT decision_id, try_number, via, state FROM rerun_claim") == [
        (decision_id, 1, "side_judge", "done")]
