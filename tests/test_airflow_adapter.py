"""The Airflow adapter: context -> RunIdentity, Decision -> RetryDecision.

Skipped when Airflow is not installed; nothing else in the suite needs it.
"""
import datetime
import types

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk import RetryAction  # noqa: E402

from remediator import core  # noqa: E402
from remediator.adapters import airflow as adapter  # noqa: E402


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


def test_no_run_id_means_no_identity():
    run = adapter.run_identity("skew_agg", None, try_number=1)
    assert run.run_key is None and not run.identified
    with pytest.raises(core.NoRunIdentity):
        adapter.Remediate("skew_agg").evaluate(RuntimeError("x"), 1, 2, None)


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
    monkeypatch.setattr(core, "judge", lambda run, log: seen.append(run) or decision)
    policy = adapter.Remediate("skew_agg", workflow_id="spark_skew_agg", task_id="run")
    out = policy.evaluate(RuntimeError("x"), 2, 2, {"run_id": "r1"})
    assert (out.action, out.retry_delay, out.reason) == (action, delay, decision.reason)
    assert seen == [core.RunIdentity("skew_agg", "r1", 2, scheduler=adapter.config.SCHEDULER,
                                     workflow_id="spark_skew_agg", task_id="run")]
