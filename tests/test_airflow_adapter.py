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
    ctx = {"run_id": "scheduled__2026-11-20T00:00:00+00:00",
           "ti": types.SimpleNamespace(try_number=2)}
    assert adapter.run_identity("skew_agg", ctx) == core.RunIdentity(
        "skew_agg", "scheduled__2026-11-20T00:00:00+00:00", 2, "spark", "batch", "airflow")
    assert adapter.run_identity("skew_agg", ctx, try_number=3).attempt == 3
    assert adapter.run_identity("skew_agg", None, try_number=1).run_key == "unknown"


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
    out = adapter.Remediate("skew_agg").evaluate(RuntimeError("x"), 2, 2, {"run_id": "r1"})
    assert (out.action, out.retry_delay, out.reason) == (action, delay, decision.reason)
    assert seen == [core.RunIdentity("skew_agg", "r1", 2, scheduler="airflow")]
