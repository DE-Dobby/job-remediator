"""The Airflow adapter: context -> RunIdentity, Decision -> RetryDecision.

Skipped when Airflow is not installed; nothing else in the suite needs it.
"""
import datetime
import types

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk import RetryAction  # noqa: E402
from airflow.sdk.exceptions import AirflowTaskTimeout  # noqa: E402

from remediator import core  # noqa: E402
from remediator.errors import SourceUnavailable  # noqa: E402
from remediator.adapters import airflow as adapter  # noqa: E402
from remediator.adapters import airflow_policy as policy  # noqa: E402

REAL_CLAIM_RETRY = adapter.claim_retry


@pytest.fixture(autouse=True)
def one_rerun_claim(monkeypatch):
    """The decisions here are not stored in a ledger: the claim (rerun_guard.py, tested in
    test_rerun_guard.py) always succeeds, and the calls are kept in `claims`."""
    claims = []
    def claim(run, d, context=None):
        claims.append((run.attempt, d.action))
        return None
    monkeypatch.setattr(adapter, "claim_retry", claim)
    monkeypatch.setattr(policy, "claim_retry", claim, raising=False)
    return claims


def test_run_identity_from_a_task_context():
    start = datetime.datetime(2026, 11, 19, tzinfo=datetime.timezone.utc)
    ctx = {"run_id": "scheduled__2026-11-20T00:00:00+00:00",
           "data_interval_start": start, "data_interval_end": start + datetime.timedelta(days=1),
           "ti": types.SimpleNamespace(try_number=2, dag_id="spark_skew_agg", task_id="run",
                                       map_index=-1)}
    run = adapter.run_identity("skew_agg", ctx)
    assert run == core.RunIdentity(
        "skew_agg", "scheduled__2026-11-20T00:00:00+00:00", 2, "spark", "batch",
        adapter.config.SCHEDULER, "spark_skew_agg", "run", -1, 0,
        "2026-11-19T00:00:00+00:00", "2026-11-20T00:00:00+00:00")
    assert adapter.run_identity("skew_agg", ctx, try_number=3).attempt == 3
    ctx["ti"].map_index = 4
    assert adapter.run_identity("skew_agg", ctx).map_index == 4


def test_the_operator_and_the_policy_can_name_the_task_themselves():
    """A RetryPolicy's context may hold no task instance; the ids it was built with are
    used, so it looks for the unit under the name the operator submitted."""
    operator = adapter.run_identity(
        "skew_agg", {"run_id": "r1", "ti": types.SimpleNamespace(
            try_number=1, dag_id="spark_skew_agg", task_id="run", map_index=-1)})
    policy = adapter.run_identity("skew_agg", {"run_id": "r1"}, 1,
                                  workflow_id="spark_skew_agg", task_id="run")
    assert policy == operator


@pytest.mark.usefixtures("strict")
def test_no_run_id_means_no_identity():
    run = adapter.run_identity("skew_agg", None, try_number=1)
    assert run.run_key is None and not run.identified
    with pytest.raises(core.NoRunIdentity):
        adapter.Remediate("skew_agg").evaluate(RuntimeError("x"), 1, 2, None)


@pytest.mark.usefixtures("strict")
@pytest.mark.parametrize("decision,action,delay", [
    (core.Decision(True, "retrying with the adjustment", applied={"executor.memory": "1g"}),
     RetryAction.RETRY, None),
    (core.Decision(True, "retrying as-is", action="retry"), RetryAction.RETRY, None),
    (core.Decision(True, "retrying as-is after 300s", action="retry_after", delay_s=300),
     RetryAction.RETRY, datetime.timedelta(seconds=300)),
    (core.Decision(False, "reached the maximum of 3 attempts"), RetryAction.FAIL, None),
])
def test_policy_maps_the_decision(monkeypatch, decision, action, delay):
    seen = []
    monkeypatch.setattr(core, "judge", lambda run, log, signal, **kw: seen.append(run) or decision)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: False)
    policy = adapter.Remediate("skew_agg", workflow_id="spark_skew_agg", task_id="run")
    out = policy.evaluate(RuntimeError("x"), 2, 2, {"run_id": "r1"})
    assert (out.action, out.retry_delay, out.reason) == (action, delay, decision.reason)
    assert seen == [core.RunIdentity("skew_agg", "r1", 2, scheduler=adapter.config.SCHEDULER,
                                     workflow_id="spark_skew_agg", task_id="run")]


@pytest.mark.parametrize("given, passed", [
    (lambda run, context: 640, {"input_rows": 640}),
    (lambda run, context: None, {}),
    (lambda run, context: 1 / 0, {}),
    (lambda run, context: -1, {})])
def test_a_callback_supplies_the_input_count_and_a_bad_one_is_ignored(monkeypatch, given, passed):
    seen = []
    monkeypatch.setattr(core, "judge", lambda run, log, signal, **kw: seen.append(kw) or
                        core.Decision(True, "retrying as-is", action="retry"))
    monkeypatch.setattr(core, "stop_unit", lambda run, log: False)
    policy = adapter.Remediate("skew_agg", workflow_id="spark_skew_agg", task_id="run",
                               input_rows=given)
    policy.evaluate(RuntimeError("x"), 1, 2, {"run_id": "r1"})
    assert seen == [{"retries_left": True, **passed}]


# ---------------------------------------------------------------- a task that timed out

RETRY = core.Decision(True, "retrying as-is", action="retry")
STOP = core.Decision(False, "hang_stuck_commit is not re-run")


def _policy(monkeypatch, judge, stop):
    """A policy whose core calls are recorded: [('judge', signal), ('stop',), ...]."""
    calls = []

    def judged(run, log, signal, **kw):
        calls.append(("judge", signal))
        if isinstance(judge, Exception):
            raise judge
        return judge

    def stopped(run, log):
        calls.append(("stop",))
        if isinstance(stop, Exception):
            raise stop
        return stop
    monkeypatch.setattr(core, "judge", judged)
    monkeypatch.setattr(core, "stop_unit", stopped)
    return adapter.Remediate("orders", workflow_id="spark_orders", task_id="run"), calls


def test_a_timeout_reaches_the_core_as_a_signal_and_a_crash_does_not(monkeypatch):
    assert adapter.signal_of(AirflowTaskTimeout()) == "timeout"
    assert adapter.signal_of(RuntimeError("driver failed")) is None
    policy, calls = _policy(monkeypatch, RETRY, True)
    out = policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    # judged first, from the job as it still runs; stopped only once that is stored
    assert calls == [("judge", "timeout"), ("stop",)]
    assert out.action == RetryAction.RETRY
    policy, calls = _policy(monkeypatch, RETRY, False)
    policy.evaluate(RuntimeError("driver failed"), 1, 2, {"run_id": "r1"})
    assert calls == [("judge", None), ("stop",)]


def test_the_job_is_stopped_whatever_was_decided(monkeypatch):
    """An escalated hang is not re-run, and its job must not finish on its own later."""
    policy, calls = _policy(monkeypatch, STOP, True)
    out = policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    assert calls == [("judge", "timeout"), ("stop",)]
    assert (out.action, out.reason) == (RetryAction.FAIL, STOP.reason)


def test_no_rerun_next_to_a_job_that_could_not_be_stopped(monkeypatch):
    policy, calls = _policy(monkeypatch, RETRY, RuntimeError("could not delete"))
    out = policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    assert out.action == RetryAction.FAIL
    assert "still running and could not be stopped" in out.reason
    assert "retrying as-is" in out.reason


@pytest.mark.usefixtures("strict")
def test_a_judgment_that_fails_still_stops_the_job(monkeypatch):
    """With re-runs allowed, Airflow falls back to the task's own retries when the policy raises; that retry
    must not start next to the hung job either."""
    monkeypatch.setattr(adapter.config, "RERUN_UNKNOWN", "allow")
    policy, calls = _policy(monkeypatch, ConnectionError("ledger down"), True)
    with pytest.raises(ConnectionError):
        policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    assert calls == [("judge", "timeout"), ("stop",)]
    policy, calls = _policy(monkeypatch, ConnectionError("ledger down"), RuntimeError("no"))
    out = policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    assert out.action == RetryAction.FAIL and out.reason.startswith("not judged, and ")


@pytest.mark.usefixtures("strict")
def test_a_judgment_that_fails_is_held_by_default(monkeypatch):
    """Nothing was judged: the task fails, so no run is made that nobody chose."""
    monkeypatch.setattr(adapter.config, "RERUN_UNKNOWN", "escalate")
    for judge in (ConnectionError("ledger down"), SourceUnavailable("log of pod: 403")):
        policy, calls = _policy(monkeypatch, judge, False)
        out = policy.evaluate(RuntimeError("driver failed"), 1, 3, {"run_id": "r1"})
        assert out.action == RetryAction.FAIL
        assert str(judge) in out.reason and "no re-run is made" in out.reason
        assert calls == [("judge", None), ("stop",)]            # the job is still stopped


@pytest.mark.usefixtures("strict")
def test_a_cluster_that_does_not_answer_leaves_the_task_to_airflows_own_retry(monkeypatch):
    """With re-runs allowed, nothing was judged, so nothing is decided: the policy raises
    and Airflow applies the task's retries. The job failed by itself, so it has ended."""
    monkeypatch.setattr(adapter.config, "RERUN_UNKNOWN", "allow")
    down = SourceUnavailable("SparkApplications in spark: GET ...: no answer")
    policy, calls = _policy(monkeypatch, down, down)
    with pytest.raises(SourceUnavailable):
        policy.evaluate(RuntimeError("driver failed"), 1, 2, {"run_id": "r1"})
    assert calls == [("judge", None), ("stop",)]


def test_a_timed_out_job_on_a_cluster_that_does_not_answer_is_not_rerun(monkeypatch):
    """Airflow gave up waiting for it, so it may still run; nobody could look."""
    down = SourceUnavailable("SparkApplications in spark: GET ...: no answer")
    policy, _ = _policy(monkeypatch, down, down)
    out = policy.evaluate(AirflowTaskTimeout(), 1, 2, {"run_id": "r1"})
    assert out.action == RetryAction.FAIL
    assert "not known whether the attempt's job still runs" in out.reason


def test_a_job_known_to_run_is_not_rerun_when_judging_failed(monkeypatch):
    policy, _ = _policy(monkeypatch, SourceUnavailable("log of pod: 403"),
                        RuntimeError("could not delete: 403 Forbidden"))
    out = policy.evaluate(RuntimeError("lost the watch"), 1, 2, {"run_id": "r1"})
    assert out.action == RetryAction.FAIL and "could not be stopped" in out.reason


def test_on_a_timeout_the_operator_leaves_the_job_for_the_policy(monkeypatch):
    """Airflow calls on_kill() right after the timeout and before the retry policy; the
    provider's on_kill deletes the SparkApplication the policy has yet to read."""
    spark = pytest.importorskip("airflow.providers.cncf.kubernetes.operators.spark_kubernetes")
    from remediator.adapters import airflow_spark

    deleted, ended = [], []
    monkeypatch.setattr(spark.SparkKubernetesOperator, "on_kill",
                        lambda self: deleted.append(self.name))
    monkeypatch.setattr(core, "overrides_for", lambda run, log: {})
    monkeypatch.setattr(core, "record_attempt",
                        lambda run, settings, succeeded, log: ended.append(succeeded))
    monkeypatch.setattr(airflow_spark.jobtypes, "get",
                        lambda name: types.SimpleNamespace(unit_name=lambda run: "orders-t1"))
    op = airflow_spark.RemediatedSparkJob(task_id="run", job="orders",
                                          render=lambda job, name, settings: "kind: x")
    ctx = {"run_id": "r1", "ti": types.SimpleNamespace(try_number=1, map_index=-1)}

    def execute(raising):
        def run(self, context):
            raise raising
        monkeypatch.setattr(spark.SparkKubernetesOperator, "execute", run)
        with pytest.raises(type(raising)):
            op.execute(ctx)
        op.on_kill()

    execute(AirflowTaskTimeout())
    assert deleted == [] and ended == [False]            # kept: the policy reads it
    execute(RuntimeError("killed"))                      # any other kill deletes as before
    assert deleted == ["orders-t1"]


def test_the_operator_submits_each_attempt_with_its_labels(monkeypatch):
    """The attempt is found again by label, so the labels are added to whatever the
    DAG's renderer wrote."""
    spark = pytest.importorskip("airflow.providers.cncf.kubernetes.operators.spark_kubernetes")
    import yaml

    from remediator import config
    from remediator.adapters import airflow_spark
    from remediator.jobtypes.spark import JOB_TYPE

    submitted = []
    monkeypatch.setattr(spark.SparkKubernetesOperator, "execute",
                        lambda self, context: submitted.append((self.name, self.application_file)))
    monkeypatch.setattr(core, "overrides_for", lambda run, log: {"executor.memory": "2g"})
    monkeypatch.setattr(core, "record_attempt", lambda run, settings, succeeded, log: None)
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    op = airflow_spark.RemediatedSparkJob(
        task_id="run", job="orders",
        render=lambda job, name, settings: yaml.safe_dump({
            "kind": "SparkApplication", "metadata": {"name": name, "labels": {"job-name": job}},
            "spec": {"driver": {}, "executor": {"memory": settings["executor.memory"]}}}))
    op.execute({"run_id": "scheduled__2026-11-20T03:00:00+00:00",
                "ti": types.SimpleNamespace(try_number=2, map_index=-1)})
    (name, manifest), = submitted
    doc = yaml.safe_load(manifest)
    labels = doc["spec"]["driver"]["labels"]
    assert labels["remediator/job"] == "orders" and labels["remediator/attempt"] == "2"
    assert name.startswith(f"orders-{labels['remediator/run'][:8]}-t2")
    assert doc["metadata"]["labels"] == {**labels, "job-name": "orders"}
    assert doc["spec"]["executor"] == {"memory": "2g", "labels": labels}
    # ... and they are the labels the job type looks for
    run = airflow_spark.run_identity("orders", {"run_id": "scheduled__2026-11-20T03:00:00+00:00",
                                                "ti": types.SimpleNamespace(try_number=2,
                                                                            map_index=-1)},
                                     workflow_id=op.dag_id, task_id="run")
    assert JOB_TYPE.labels(run) == labels


# ---------------------------------------------------------------- one re-run per attempt

def test_a_re_run_that_was_already_claimed_is_not_made_again(monkeypatch):
    """The retry policy claims the re-run before it answers `retry`. A second evaluation of
    the same failure (a restart, the side judge) finds it claimed and fails the task."""
    from remediator import rerun_guard
    decision = core.Decision(True, "retrying as-is", action="retry", decision_id=5)
    monkeypatch.setattr(adapter, "claim_retry", REAL_CLAIM_RETRY)
    monkeypatch.setattr(core, "judge", lambda run, log, signal, **kw: decision)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: False)
    answers = iter([(11, None), (None, "re-run already claimed (claimed) by airflow_retry")])
    monkeypatch.setattr(rerun_guard, "claim", lambda run, decision_id, via, **kw: next(answers))
    p = adapter.Remediate("skew_agg", workflow_id="spark_skew_agg", task_id="run")
    first = p.evaluate(RuntimeError("x"), 1, 3, {"run_id": "r1"})
    second = p.evaluate(RuntimeError("x"), 1, 3, {"run_id": "r1"})
    assert first.action == RetryAction.RETRY
    assert second.action == RetryAction.FAIL and "already claimed" in second.reason


@pytest.mark.usefixtures("strict")
def test_a_ledger_that_cannot_record_the_claim_holds_the_attempt(monkeypatch):
    from remediator import rerun_guard
    decision = core.Decision(True, "retrying as-is", action="retry", decision_id=5)
    monkeypatch.setattr(adapter, "claim_retry", REAL_CLAIM_RETRY)
    monkeypatch.setattr(core, "judge", lambda run, log, signal, **kw: decision)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: False)

    def down(run, decision_id, via, **kw):
        raise RuntimeError("ledger down")
    monkeypatch.setattr(rerun_guard, "claim", down)
    out = adapter.Remediate("skew_agg", workflow_id="spark_skew_agg", task_id="run").evaluate(
        RuntimeError("x"), 1, 3, {"run_id": "r1"})
    assert out.action == RetryAction.FAIL and "could not be claimed" in out.reason


def test_a_decision_that_is_not_stored_cannot_be_claimed():
    d = core.Decision(True, "retrying as-is", action="retry")
    assert "not stored" in REAL_CLAIM_RETRY(core.RunIdentity("j", "r1", 1), d)
