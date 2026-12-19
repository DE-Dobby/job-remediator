"""A job that never fails but hangs: the scheduler's deadline passes, the attempt is
judged from the job as it still runs, and the job is stopped once that is stored.

Nothing here was captured from a cluster. The fixtures (tests/fixtures/hang_*.json,
timeout_*.json) are collector.collect(..., signal="timeout") over the hand-written
SparkApplication, pods, driver log and REST answers in CASES below; the REST answers
follow the field names of Spark's REST API, the log lines the cited sources' wording.
"""
import datetime
import json
import types

import pytest

from remediator import config, core, kube, rules
from remediator.jobtypes.spark import JOB_TYPE, collector, signals
from remediator.jobtypes.spark.classifier import classify, current_value
from tests.conftest import FIXTURES
from tests.kubefake import FakeKube

APP = "orders-daily-f00a15ec-t1-6eddf807"
APP_ID = "spark-3f2c9d1e8a7b4c6d"
NOW = datetime.datetime(2026, 11, 20, 4, 11, 40, tzinfo=datetime.timezone.utc)   # 1h deadline
UNSCHEDULABLE = ("0/3 nodes are available: 3 Insufficient memory. preemption: 0/3 nodes are "
                 "available: 3 No preemption victims found for incoming pod.")


def _pod(name, role, phase="Running", exec_id=None, conditions=None, waiting=None):
    labels = {"spark-role": role, "sparkoperator.k8s.io/app-name": APP}
    if exec_id:
        labels["spark-exec-id"] = exec_id
    status = {"phase": phase, "conditions": conditions or []}
    if waiting:
        status["containerStatuses"] = [{"state": {"waiting": {"reason": waiting}}}]
    elif phase == "Running":
        status["containerStatuses"] = [{"state": {"running": {}}}]
    return {"metadata": {"name": name, "labels": labels}, "status": status}


def _executors(n=2, phase="Running", unschedulable=False, waiting=None):
    cond = ([{"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
              "message": UNSCHEDULABLE}] if unschedulable else [])
    return [_pod(f"orders-daily-exec-{i}", "executor", phase, str(i), cond, waiting)
            for i in range(1, n + 1)]


def _stage(stage_id, status, tasks=8, active=0, complete=0, submitted="03:12:10",
           completed=None):
    out = {"stageId": stage_id, "attemptId": 0, "status": status, "numTasks": tasks,
           "numActiveTasks": active, "numCompleteTasks": complete, "numFailedTasks": 0,
           "submissionTime": f"2026-11-20T{submitted}.000GMT"}
    if completed:
        out["completionTime"] = f"2026-11-20T{completed}.000GMT"
    return out


def _task(index, status, launched, duration_ms=None):
    t = {"index": index, "status": status, "launchTime": f"2026-11-20T{launched}.000GMT"}
    if duration_ms is not None:
        t["duration"] = duration_ms
    return t


DRIVER = _pod(f"{APP}-driver", "driver")
SQL_READ = [{"id": 0, "status": "RUNNING", "nodes": [{"nodeName": "HashAggregate"},
                                                     {"nodeName": "Exchange"}]}]
SQL_WRITE = [{"id": 0, "status": "RUNNING", "nodes": [{"nodeName": "AppendData"},
                                                      {"nodeName": "HashAggregate"}]}]
LOG_RUNNING = ("26/11/20 03:12:09 INFO DAGScheduler: Submitting 8 missing tasks from "
               "ShuffleMapStage 0\n")
# Iceberg SparkWrite.commitOperation: a start line and no "Committed in <n> ms" after it
LOG_COMMIT = (LOG_RUNNING +
              "26/11/20 03:19:58 INFO DAGScheduler: Job 3 finished: append, took 412.5 s\n"
              "26/11/20 03:19:58 INFO SparkWrite: Committing append with 12 new data files "
              "to table lake.sales.orders\n")

# fixture -> (pods, driver log, REST answers by path under applications/<id>/, expected
#             error_code, failure_mode, the rule's action)
CASES = {
    # The driver asked for two executors; both fit no node. One stage waits, no task ran.
    "hang_no_executors": (
        [DRIVER, *_executors(phase="Pending", unschedulable=True)], LOG_RUNNING,
        {"stages": [_stage(0, "ACTIVE")], "stages/0/0?details=true": {"tasks": {}},
         "executors": [{"id": "driver"}], "sql": SQL_READ},
        "hang_no_executors", "unschedulable", "retry_after"),
    # 199 of 200 tasks done by 03:20; one has been running since 03:14 and nothing
    # finished for 51 minutes.
    "hang_stuck_stage": (
        [DRIVER, *_executors()], LOG_RUNNING,
        {"stages": [_stage(0, "COMPLETE", complete=8, completed="03:13:55"),
                    _stage(1, "ACTIVE", tasks=200, active=1, complete=199, submitted="03:14:00")],
         "stages/1/0?details=true": {"tasks": {
             "7": _task(7, "SUCCESS", "03:14:01", 21000),
             "8": _task(8, "SUCCESS", "03:19:40", 23000),
             "9": _task(9, "RUNNING", "03:14:01")}},
         "executors": [{"id": "driver"}, {"id": "1"}, {"id": "2"}], "sql": SQL_READ},
        "hang_stuck_stage", "straggler", "retry"),
    # Every stage is done; the driver logged that it started the commit and never that
    # it finished.
    "hang_stuck_commit": (
        [DRIVER, *_executors()], LOG_COMMIT,
        {"stages": [_stage(0, "COMPLETE", complete=8, completed="03:13:55"),
                    _stage(1, "COMPLETE", tasks=200, complete=200, completed="03:19:58")],
         "executors": [{"id": "driver"}, {"id": "1"}, {"id": "2"}], "sql": SQL_WRITE},
        "hang_stuck_commit", "table_commit", "escalate"),
    # A task finished 25 seconds before the deadline: the job is slow, not hung.
    "timeout_still_progressing": (
        [DRIVER, *_executors()], LOG_RUNNING,
        {"stages": [_stage(0, "ACTIVE", tasks=200, active=2, complete=61, submitted="03:12:10")],
         "stages/0/0?details=true": {"tasks": {
             "60": _task(60, "SUCCESS", "04:10:20", 55000),
             "61": _task(61, "RUNNING", "04:10:30"),
             "62": _task(62, "RUNNING", "04:11:16")}},
         "executors": [{"id": "driver"}, {"id": "1"}, {"id": "2"}], "sql": SQL_READ},
        "timeout_unknown", "still_progressing", "escalate"),
}


def _cluster(pods, log, rest, state="RUNNING", ui=True) -> FakeKube:
    """Put hand-written objects behind the collector's cluster calls. `rest` is what the
    driver's REST API answers; with ui=False the driver does not answer."""
    c = FakeKube()
    c.rest = rest
    c.apps[("spark", APP)] = {
        "metadata": {"name": APP, "uid": "5f0c1b9e-2a77-4f0e-9c55-7e1f6a2d9b10",
                     "labels": {"job-name": "orders_daily", "run-id": APP}},
        "spec": {"type": "Python", "sparkConf": {"spark.eventLog.enabled": "true"},
                 "driver": {"cores": 1, "memory": "1g",
                            "env": [{"name": "AWS_REGION", "value": "us-east-1"}]},
                 "executor": {"cores": 1, "memory": "1g", "instances": 2}},
        "status": {"sparkApplicationId": APP_ID,
                   "applicationState": {"state": state},
                   "lastSubmissionAttemptTime": "2026-11-20T03:11:38Z",
                   "driverInfo": {"podName": f"{APP}-driver"}}}
    c.pods = {("spark", p["metadata"]["name"]): p for p in pods}
    c.logs[("spark", f"{APP}-driver")] = log
    if ui:
        c.proxy = {f"api/v1/applications/{APP_ID}/{path}": answer for path, answer in rest.items()}
    return c


@pytest.fixture
def cluster(monkeypatch):
    """Return a function that puts one of CASES (or its own parts) behind the collector."""
    monkeypatch.setattr(collector, "history", lambda path: None)     # no History Server
    monkeypatch.setattr(collector, "_now", lambda: NOW)
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    monkeypatch.setattr(config, "NAMESPACES", ("spark",))
    monkeypatch.setattr(collector, "STOP_POLL_S", 0)

    def put(case=None, **parts):
        pods, log, rest = CASES[case][:3] if case else ([DRIVER], "", {})
        c = _cluster(parts.pop("pods", pods), parts.pop("log", log), parts.pop("rest", rest),
                     **parts)
        monkeypatch.setattr(kube, "client", lambda: c)
        return c
    return put


def _classified(ev):
    cls = classify(ev)
    return cls["error_code"], cls["failure_mode"]


# ---------------------------------------------------------------- collecting from a live job

@pytest.mark.parametrize("case", CASES)
def test_fixtures_are_what_the_collector_reads_from_the_live_job(cluster, case):
    cluster(case)
    ev = collector.collect(APP, signal="timeout")
    assert ev == json.loads((FIXTURES / f"{case}.json").read_text())


def test_a_timed_out_job_is_recorded_as_a_failed_attempt_that_was_still_running(cluster):
    cluster("hang_stuck_stage")
    ev = collector.collect(APP, signal="timeout")
    assert (ev["state"], ev["signal"], ev["live"]["state"]) == ("FAILED", "timeout", "RUNNING")
    assert (ev["failed_at"], ev["duration_s"]) == ("2026-11-20T04:11:40Z", 3602.0)
    live = ev["live"]
    assert live["ui"] == "driver" and live["stages_complete"] == 1
    assert live["executors"] == {"requested": 2, "dynamic": False, "pods": 2, "running": 2,
                                 "pending": 0, "unschedulable": 0, "image_wait": 0,
                                 "registered": 2}
    assert live["active_stages"] == [{
        "stage_id": 1, "attempt_id": 0, "num_tasks": 200, "tasks_active": 1,
        "tasks_complete": 199, "tasks_failed": 0, "running_s": 3460.0,
        "idle_s": 3097.0,              # the last task finished at 03:20:03
        "longest_task_s": 3459.0, "median_done_s": 22.0}]
    assert live["idle_s"] == 3097.0


def test_a_stage_with_no_finished_task_is_described_without_a_median(cluster, monkeypatch):
    """Seen on k3d: every task of the only stage hung, and the evidence read "a median
    Nones"."""
    monkeypatch.setattr(config, "HANG_IDLE_S", 60)
    cluster("hang_stuck_stage")
    ev = collector.collect(APP, signal="timeout")
    ev["live"]["active_stages"][0].update(tasks_complete=0, tasks_active=200,
                                          median_done_s=None)
    out = classify(ev)
    assert out["error_code"] == "hang_stuck_stage"
    text = " ".join(out["evidence"])
    assert "0 of 200 tasks done" in text and "None" not in text and "median" not in text


def test_without_a_signal_a_running_job_is_collected_as_it_is(cluster):
    cluster("hang_stuck_stage")
    ev = collector.collect(APP)
    assert ev["state"] == "RUNNING" and "live" not in ev and "signal" not in ev


def test_a_job_that_ended_as_the_deadline_passed_is_judged_as_the_failure_it_is(cluster):
    """The deadline and the job's own failure can coincide. The job is no longer
    running, so there is nothing live to read and the crash branches decide."""
    cluster("hang_stuck_stage", state="FAILED")
    ev = collector.collect(APP, signal="timeout")
    assert ev["signal"] == "timeout" and "live" not in ev and ev["state"] == "FAILED"
    assert classify(ev)["error_code"] not in ("hang_stuck_stage", "timeout_unknown")


def test_the_history_server_is_asked_when_the_driver_does_not_answer(cluster, monkeypatch):
    c = cluster("hang_stuck_stage", ui=False)
    asked = []
    monkeypatch.setattr(collector, "history",
                        lambda path: asked.append(path) or c.rest.get(path.split("/", 2)[2]))
    live = collector.collect(APP, signal="timeout")["live"]
    assert live["ui"] == "history" and live["active_stages"][0]["tasks_complete"] == 199
    assert f"applications/{APP_ID}/stages/1/0?details=true" in asked


def test_commit_progress_reads_whether_the_log_ends_inside_a_commit():
    started = "INFO SparkWrite: Committing append with 12 new data files to table lake.t"
    assert collector.commit_progress(started) == {"open": True, "kind": "table_commit"}
    assert collector.commit_progress(started + "\nINFO SparkWrite: Committed in 812 ms") == {
        "open": False, "kind": None}
    # the second commit of a job that commits twice
    assert collector.commit_progress(
        started + "\nINFO SnapshotProducer: Committed snapshot 71 (MergeAppend)\n" + started
    )["open"]
    files = "INFO FileFormatWriter: Start to commit write Job 0b9d1e."
    assert collector.commit_progress(files) == {"open": True, "kind": "file_commit"}
    assert not collector.commit_progress(
        files + "\nINFO FileFormatWriter: Write Job 0b9d1e committed. Elapsed time: 91 ms.")["open"]
    v2 = "INFO OverwriteByExpressionExec: Data source write support IcebergBatchWrite is committing."
    assert collector.commit_progress(v2)["open"]
    assert not collector.commit_progress(v2.replace("is committing.", "committed."))["open"]
    assert collector.commit_progress("INFO DAGScheduler: Job 3 finished") == {
        "open": False, "kind": None}


# ---------------------------------------------------------------- classifying

@pytest.mark.parametrize("case", CASES)
def test_hang_types_and_their_rules(evidence, ruleset, case):
    code, mode, action = CASES[case][3:]
    ev = evidence(case)
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == (code, mode)
    assert cls["error_class"] == "timeout"
    assert cls["evidence"][0] == ("the scheduler's deadline passed after 3602.0s; the job was "
                                  "still RUNNING")
    sug = rules.choose(code, *ruleset(code), ev["config"], mode, current_value)
    assert sug["action"] == action


def test_every_seeded_hang_type_has_a_fixture(ruleset):
    seeded = {"hang_no_executors", "hang_stuck_stage", "hang_stuck_commit", "timeout_unknown"}
    assert seeded == {c[3] for c in CASES.values()}
    assert all(ruleset(code)[1] for code in seeded)
    assert ruleset("hang_stuck_commit")[0] is False      # nothing may re-run it


def test_a_timeout_is_never_read_as_a_crash(evidence):
    """An exception logged by a job that kept running did not end it. Without the
    signal the same evidence is a crash; with it, it is the hang."""
    ev = evidence("hang_stuck_stage")
    ev["log"].update(jvm_oom=True, exit52=True)
    assert _classified(ev) == ("hang_stuck_stage", "straggler")
    del ev["signal"]
    assert _classified(ev)[0] == "heap"


def test_no_executors_modes(evidence, ruleset):
    def rule(mode):
        return rules.choose("hang_no_executors", *ruleset("hang_no_executors"), {}, mode,
                            current_value)["action"]

    ev = evidence("hang_no_executors")
    for e in ev["executors"]:
        e.update(unschedulable=None, waiting_reason="ImagePullBackOff")
    assert _classified(ev) == ("hang_no_executors", "executor_image")
    assert rule("executor_image") == "escalate"          # waiting pulls no image

    for e in ev["executors"]:
        e.update(waiting_reason="ContainerCreating")
    assert _classified(ev) == ("hang_no_executors", "pending")
    assert rule("pending") == rule("unschedulable") == "retry_after"

    # The driver never got a pod created for any executor
    ev["executors"] = []
    ev["live"]["executors"].update(pods=0, pending=0, unschedulable=0)
    ev["live"]["active_stages"] = []
    assert _classified(ev) == ("hang_no_executors", "none_created")
    ev["log"]["exceptions"] = [{"class": "io.fabric8.kubernetes.client.KubernetesClientException",
                                "message": 'pods "orders-exec-1" is forbidden: exceeded quota: '
                                           "compute, requested: memory=1433Mi"}]
    assert _classified(ev) == ("quota_exceeded", "executor")     # the existing type and rule


def test_one_pending_executor_next_to_running_ones_is_not_no_executors(evidence):
    ev = evidence("hang_stuck_stage")
    ev["executors"][1].update(phase="Pending", unschedulable=UNSCHEDULABLE)
    ev["live"]["executors"].update(running=1, pending=1, unschedulable=1, registered=1)
    assert _classified(ev) == ("hang_stuck_stage", "straggler")


def test_idle_executors_under_dynamic_allocation_are_not_a_hang_for_executors(evidence):
    """No executor and nothing waiting for one: the driver works alone."""
    ev = evidence("hang_stuck_commit")
    ev["executors"] = []
    ev["live"]["executors"].update(dynamic=True, pods=0, running=0, registered=0)
    ev["live"]["commit"] = {"open": False, "kind": None}
    ev["live"]["write_running"] = False
    assert _classified(ev) == ("timeout_unknown", "driver_idle")


def test_stuck_stage_needs_the_idle_time(evidence, monkeypatch):
    ev = evidence("hang_stuck_stage")
    ev["live"]["active_stages"][0].update(tasks_complete=40, tasks_active=2)
    assert _classified(ev) == ("hang_stuck_stage", "no_progress")
    monkeypatch.setattr(config, "HANG_IDLE_S", 3600)             # 3097s idle is under it
    assert _classified(ev) == ("timeout_unknown", "still_progressing")


def test_a_commit_is_read_before_executors_and_stages(evidence):
    """During a commit no task runs and the executors may be gone already."""
    ev = evidence("hang_stuck_commit")
    ev["executors"] = []
    ev["live"]["executors"].update(pods=0, running=0, registered=0)
    assert _classified(ev) == ("hang_stuck_commit", "table_commit")

    # No commit line in the log, but a writing query with every task done and idle
    ev = evidence("hang_stuck_commit")
    ev["live"]["commit"] = {"open": False, "kind": None}
    assert _classified(ev) == ("hang_stuck_commit", "write_after_tasks")
    ev["live"]["stages_complete"] = 0                            # still planning: not a commit
    assert _classified(ev) == ("timeout_unknown", "driver_idle")


def test_a_driver_that_never_ran(evidence):
    ev = evidence("hang_no_executors")
    ev["executors"] = []
    ev["driver"].update(phase="Pending", unschedulable=UNSCHEDULABLE)
    assert _classified(ev) == ("pod_unschedulable", "driver_pending")
    ev["driver"].update(unschedulable=None, waiting_reason="ErrImagePull")
    assert _classified(ev) == ("image_pull", "driver_image")
    ev["driver"].update(waiting_reason="ContainerCreating")      # e.g. a missing ConfigMap
    assert _classified(ev) == ("timeout_unknown", "driver_not_started")
    ev["driver"] = None
    assert _classified(ev) == ("timeout_unknown", "driver_not_started")


def test_no_live_evidence(cluster):
    cluster(pods=[DRIVER, *_executors()], ui=False)
    ev = collector.collect(APP, signal="timeout")
    assert ev["live"]["ui"] is None
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("timeout_unknown", "no_live_evidence")


def test_signals_say_it_was_a_timeout_and_what_the_job_was_doing(evidence):
    keys = lambda case: {s[0] for s in signals.extract(evidence(case))}   # noqa: E731
    assert {"task.timeout", "live.executors=none", "live.executors_pending",
            "pod.unschedulable=executor"} <= keys("hang_no_executors")
    assert {"task.timeout", "live.stage_active", "live.idle"} <= keys("hang_stuck_stage")
    assert {"task.timeout", "live.commit_open", "live.write_running"} <= keys("hang_stuck_commit")
    assert "live.idle" not in keys("timeout_still_progressing")
    # nothing a job wrote: the table in the commit line is in no key or value
    for case in CASES:
        assert "lake" not in json.dumps(signals.extract(evidence(case)))
    assert "task.timeout" not in keys("commit_conflict")


# ---------------------------------------------------------------- stopping the job

def test_stop_deletes_a_running_job_and_waits_for_its_pods(cluster):
    c = cluster("hang_stuck_stage")
    assert JOB_TYPE.stop(APP) is True
    # only the object that was read is deleted, and its pods are waited for
    assert c.changes() == [("delete_app", "spark", APP, "5f0c1b9e-2a77-4f0e-9c55-7e1f6a2d9b10")]
    assert c.calls[-1] == ("list_pods", "spark", f"sparkoperator.k8s.io/app-name={APP}")
    assert JOB_TYPE.stop(APP) is False                   # gone: nothing to stop


def test_stop_says_when_the_pods_outlive_the_job(cluster, monkeypatch):
    c = cluster("hang_stuck_stage")
    c.keep_pods = True
    monkeypatch.setattr(collector, "STOP_TIMEOUT_S", 0)
    with pytest.raises(RuntimeError, match=f"its pods are not gone: {APP}-driver"):
        JOB_TYPE.stop(APP)


def test_stop_does_not_take_a_cluster_that_did_not_answer_for_a_job_that_ended(cluster):
    """`kubectl get` printing nothing was read as "there is no such job", and the re-run
    went ahead next to a job that might still run."""
    c = cluster("hang_stuck_stage")
    c.fail["get_app"] = kube.KubeError("GET ...: no answer ReadTimeoutError")
    with pytest.raises(RuntimeError, match="could not delete .* no answer"):
        JOB_TYPE.stop(APP)
    assert c.changes() == []


@pytest.mark.parametrize("state", collector.ENDED_STATES)
def test_stop_keeps_a_job_that_has_ended(cluster, state):
    """A failed job holds nothing and is still the evidence of its failure."""
    c = cluster("hang_stuck_stage", state=state)
    assert JOB_TYPE.stop(APP) is False and c.changes() == []


def test_stop_says_when_the_job_may_still_be_running(cluster, monkeypatch):
    c = cluster("hang_stuck_stage")
    c.fail["delete_app"] = kube.KubeError("DELETE ...: 403 Forbidden", 403)
    with pytest.raises(RuntimeError, match="could not delete .* 403 Forbidden"):
        JOB_TYPE.stop(APP)


def test_a_task_log_collector_has_nothing_to_stop(monkeypatch):
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    assert JOB_TYPE.stop("anything") is False


# ---------------------------------------------------------------- the whole flow

def test_no_executors_waits_once_then_is_a_humans(world):
    """The hung job is stopped after each judgment; the second timeout is not waited
    for again."""
    jt, submitted, d = world["play"](
        "orders_daily", "r1", {1: "hang_no_executors", 2: "hang_no_executors", 3: None},
        signals={1: "timeout", 2: "timeout"})
    assert jt.signals_seen == {1: "timeout", 2: "timeout"}
    assert jt.stopped == ["orders_daily-r1-t1", "orders_daily-r1-t2"]
    assert len(submitted) == 2 and submitted == [{}, {}]
    assert (d.action, d.error_code) == ("escalate", "hang_no_executors")
    assert "already re-run as-is 1 time(s)" in d.reason
    first, second = world["ledger"].decisions
    assert first["action"] == "retry_after" and world["ledger"].failures[0]["delay_s"] == 300
    assert second["action"] == "escalate"
    # the first decision's outcome: the re-run failed the same way
    assert world["ledger"].outcomes[first["decision_id"]] == "failed_same"


def test_stuck_stage_is_rerun_and_the_rerun_completes(world):
    jt, submitted, d = world["play"]("orders_daily", "r1", {1: "hang_stuck_stage", 2: None},
                                     signals={1: "timeout"})
    assert d is None and jt.stopped == ["orders_daily-r1-t1"]
    (decision,) = world["ledger"].decisions
    assert (decision["action"], decision["error_code"]) == ("retry", "hang_stuck_stage")
    assert world["ledger"].outcomes[decision["decision_id"]] == "succeeded"
    assert any(line.startswith("stopped orders_daily-r1-t1") for line in world["log"])


def test_stuck_commit_is_stopped_and_never_rerun(world):
    jt, submitted, d = world["play"]("orders_daily", "r1", {1: "hang_stuck_commit", 2: None},
                                     signals={1: "timeout"})
    assert (d.retry, d.action, d.error_code) == (False, "escalate", "hang_stuck_commit")
    assert len(submitted) == 1 and jt.stopped == ["orders_daily-r1-t1"]
    f = world["ledger"].failures[0]
    assert {"task.timeout", "live.commit_open"} <= {s[0] for s in f["signals"]}
    assert not world["ledger"].candidates        # retryable=false: nothing to score


def test_judging_again_after_the_job_was_stopped_returns_the_same_decision(world):
    """The unit is deleted once judged, so it can no longer be collected. The decision
    is found by the attempt."""
    jt, _, _ = world["play"]("orders_daily", "r1", {1: "hang_stuck_stage", 2: None},
                             signals={1: "timeout"})
    run = core.RunIdentity("orders_daily", "r1", 1, scheduler="test")
    assert jt.find(run) is None
    again = core.judge(run, log=world["log"].append, jev_client=None, signal="timeout")
    assert (again.action, again.error_code, again.decision_id) == ("retry", "hang_stuck_stage", 1)
    assert len(world["ledger"].decisions) == 1
    # an attempt that never left anything is still "not found"
    never = core.judge(core.RunIdentity("orders_daily", "r9", 1, scheduler="test"),
                       log=world["log"].append, jev_client=None)
    assert not never.retry and never.reason.startswith("no spark job found")


def test_stop_unit_leaves_a_failed_job_and_an_unnamed_run_alone(world):
    jt, _, d = world["play"]("skew_agg", "r1", {1: "ansi_error"})
    run = core.RunIdentity("skew_agg", "r1", 1, scheduler="test")
    assert core.stop_unit(run, log=world["log"].append) is False and jt.stopped == []
    assert jt.find(run)                                  # kept for its evidence
    assert core.stop_unit(core.RunIdentity("skew_agg", None, 1)) is False


def test_cli_shows_what_a_running_job_would_be_read_as_and_stops_nothing(cluster, capsys):
    from remediator import cli
    c = cluster("hang_no_executors")
    cli.main(["collect", APP, "--timeout"])
    out, err = capsys.readouterr()
    assert json.loads(out)["live"]["executors"]["pending"] == 2
    assert err.startswith("-> hang_no_executors/unschedulable")
    assert c.changes() == [] and ("spark", APP) in c.apps


# --- a job that is killed and restarted until the deadline ----------------------------

def _kill_loop(pods, python=False):
    ev = json.loads((FIXTURES / "hang_stuck_stage.json").read_text())
    ev["oom_killed"] = [{"pod_name": f"x-exec-{i}", "executor_id": str(i), "role": "executor",
                         "exit_code": 137, "reason": "OOMKilled", "phase": "Failed"}
                        for i in range(1, pods + 1)]
    ev["history"] = {**(ev.get("history") or {}), "sql_has_python": python}
    return ev


@pytest.mark.parametrize("pods,python,expect", [
    (3, False, ("jvm_overhead", "container_sigkill")),
    (9, True, ("python_mem", "container_sigkill")),
    (2, False, None),                       # two kills are a retry, not a loop
])
def test_executors_killed_again_and_again_in_a_running_job_are_a_memory_failure(
        pods, python, expect):
    cls = classify(_kill_loop(pods, python))
    got = (cls["error_code"], cls["failure_mode"])
    if expect:
        assert got == expect
        assert any("OOMKilled" in line for line in cls["evidence"])
    else:
        assert got[0].startswith(("hang_", "timeout_"))


def test_a_killed_loop_job_gets_the_overhead_lever(ruleset):
    cls = classify(_kill_loop(4))
    ev = _kill_loop(4)
    sug = rules.choose(cls["error_code"], *ruleset(cls["error_code"]), ev["config"],
                       cls["failure_mode"], current_value, lambda *a: None)
    assert sug["suggest_path"] == "executor.memoryOverhead"
