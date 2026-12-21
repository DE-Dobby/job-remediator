"""The shipped default holds a re-run nobody declared safe: no extra run is made for a job
with no declared outputs, when the declaration cannot be read, when judging raises, when
the failure cannot be queued, or for a declared external write.

REMEDIATOR_RERUN_UNKNOWN=allow opts back in to the old behaviour. The flows run on the
in-memory ledger (conftest.py); the Airflow adapter is tested where Airflow is installed.
"""
import importlib
import types

import pytest

from remediator import config, core, sidejudge
from remediator.core import RunIdentity

ORDERS = "lake.sales.orders"


@pytest.fixture(autouse=True)
def shipped_default(monkeypatch):
    """conftest.py opts every test in to 'allow'; these run on what is shipped."""
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")


def declare(world, job, safe):
    world["ledger"].declare(RunIdentity(job, "r1", 1, scheduler="test"), ORDERS, safe)


def test_the_default_is_to_hold(monkeypatch, tmp_path):
    monkeypatch.delenv("REMEDIATOR_RERUN_UNKNOWN", raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", str(tmp_path / "no.env"))    # not this machine's
    try:
        importlib.reload(config)
        assert config.RERUN_UNKNOWN == "escalate" and not config.rerun_unknown_allowed()
    finally:
        monkeypatch.undo()
        importlib.reload(config)


@pytest.mark.parametrize("value, allowed", [("allow", True), (" Allow ", True),
                                            ("escalate", False), ("hold", False),
                                            ("alow", False), ("", False)])
def test_only_the_word_allow_opts_in(monkeypatch, value, allowed):
    monkeypatch.setenv("REMEDIATOR_RERUN_UNKNOWN", value)
    try:
        importlib.reload(config)
        assert config.rerun_unknown_allowed() is allowed
    finally:
        monkeypatch.undo()
        importlib.reload(config)


# ---------------------------------------------------------------- runs made, per case

def test_a_job_with_no_declared_outputs_is_not_rerun(world):
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert len(submitted) == 1 and d.action == "escalate" and not d.retry
    assert world["ledger"].decisions[-1]["rerun_refused"] == "not_declared_safe"


def test_outputs_that_cannot_be_read_do_not_start_a_rerun(world, monkeypatch):
    declare(world, "orders", "yes")

    def broken(conn, job_id, at):
        raise RuntimeError("relation job_output does not exist")
    monkeypatch.setattr(world["ledger"], "rerun_safety", broken)
    _, submitted, d = world["play"]("orders", "r1", {1: "executor_evicted", 2: None})
    assert len(submitted) == 1 and d.action == "escalate"
    assert world["ledger"].decisions[-1]["rerun_refused"] == "not_declared_safe"


def test_a_write_that_may_be_partial_in_a_declared_external_table_is_not_rerun(world):
    declare(world, "orders", "no")
    _, submitted, d = world["play"]("orders", "r1", {1: "commit_conflict", 2: None})
    assert len(submitted) == 1 and d.action == "escalate"
    assert world["ledger"].decisions[-1]["rerun_refused"] == "declared_unsafe"


def test_a_job_declared_safe_is_still_rerun(world):
    declare(world, "orders", "yes")
    _, submitted, d = world["play"]("orders", "r1", {1: "commit_conflict", 2: None})
    assert len(submitted) == 2 and d is None


def test_the_owner_can_opt_back_in(world, monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert len(submitted) == 2 and d is None


def test_an_undeclared_job_is_not_given_a_step_back(world, monkeypatch):
    """A step back can fail an attempt on purpose, which needs a re-run nobody allowed."""
    assert core._may_fail_once(world["ledger"], core.ledger.Ids(1, 1), print) is False
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    assert core._may_fail_once(world["ledger"], core.ledger.Ids(1, 1), print) is True


# ---------------------------------------------------------------- the Airflow adapters

@pytest.fixture
def airflow():
    pytest.importorskip("airflow.sdk")
    from airflow.sdk import RetryAction

    from remediator.adapters import airflow as adapter
    return adapter, RetryAction


CTX = {"run_id": "r1", "ti": types.SimpleNamespace(try_number=1, dag_id="d", task_id="t",
                                                   map_index=-1)}


@pytest.mark.usefixtures("strict")
def test_a_judgment_that_raises_makes_no_extra_run(airflow, monkeypatch):
    adapter, action = airflow

    def down(run, log, signal, **kw):
        raise ConnectionError("ledger down")
    monkeypatch.setattr(core, "judge", down)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: None)
    out = adapter.Remediate("orders", mode="sync").evaluate(RuntimeError("x"), 1, 3, CTX)
    assert out.action == action.FAIL and "ledger down" in out.reason
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")           # the old fallback
    with pytest.raises(ConnectionError):
        adapter.Remediate("orders", mode="sync").evaluate(RuntimeError("x"), 1, 3, CTX)


@pytest.mark.usefixtures("strict")
def test_a_queue_that_cannot_be_written_makes_no_extra_run(airflow, monkeypatch):
    adapter, action = airflow

    def down(run, signal):
        raise RuntimeError("queue down")
    monkeypatch.setattr(sidejudge, "enqueue", down)
    monkeypatch.setattr(core, "stop_unit", lambda run, log: None)
    out = adapter.Remediate("orders", mode="async").evaluate(RuntimeError("x"), 1, 3, CTX)
    assert out.action == action.FAIL and "queue down" in out.reason
