"""Real ledger and governor, synthetic failure collector and scheduler."""
import os
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from remediator import config, core, ledger
from remediator.dependency_recovery import Retry
from remediator.recovery_example import example
from remediator.recovery_flow import recover
from tests.test_flow_db import db  # noqa: F401
from tests.test_rerun_race_db import DAG, RUN, TASK, airflow  # noqa: F401


@pytest.mark.skipif(not os.getenv("REMEDIATOR_TEST_DSN"), reason="needs Postgres")
def test_live_governor_and_claim(db, airflow, monkeypatch, tmp_path):
    now = datetime.now(timezone.utc)
    args = example(tmp_path.resolve(), now)
    w = args["schedule"][0]
    identity = dict(scheduler="airflow:test", workflow_id=DAG, task_id=TASK, job_type="airflow_task")
    monkeypatch.setattr(config, "SCHEDULER", identity["scheduler"])
    ledger.sync_outputs(db["conn"], [
        dict(**identity, job=w.key[0], external_writes="none",
             outputs=[dict(kind="path", identifier=str(w.file.path), rerun_safe="yes",
                           write_mode="overwrite_partition")])])
    db["q"]("UPDATE cascade_policy SET mode='auto' WHERE active RETURNING 1")
    _, decision = db["play"](w.key[0], RUN, {1: "auth_expired"}, **identity)
    run = core.RunIdentity(w.key[0], RUN, 1, **identity)
    retry = Retry(run, decision.decision_id, (), now.timestamp() + 300, w.transform)
    args["schedule"][0] = replace(w, route="retry", retry=retry, transform=None)
    args["observations"] = [dict(job=w.key[0], partition=w.key[1], version="v1", attempt=1,
                                 state="failed", kind="local", code="auth_expired", at=int(now.timestamp()))]
    probe = args["probe"]
    args["probe"] = lambda job: replace(probe(job), owner="ledger", attempt=1)
    ledger.add_pause(db["conn"], "global", "", "maintenance", "operator")
    held = recover(**args, execute=True)["work"][0]
    assert "paus" in held["reason"] and not w.file.path.exists(), held
    db["q"]("UPDATE pause SET resumed_at=now(), resumed_by='operator' RETURNING 1")
    result = recover(**args, execute=True)["work"][0]
    assert result["state"] == "done", result
    assert airflow.clears == 0
    assert db["q"]("SELECT state FROM rerun_claim") == [("done",)]
