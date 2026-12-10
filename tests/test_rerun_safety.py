"""Re-run safety on the rule path: a job whose outputs are declared rerun_safe=no is not
re-run after a failure that may have left a partial write; what happens to an undeclared
job is a setting; an attempt that never started is re-run whatever the declaration.

The flows run on the in-memory ledger with the fixture job type (conftest.py). The
stored columns are checked against a real Postgres in test_ledger_db.py and
test_flow_db.py.
"""
import pathlib
import shutil

import pytest

from remediator import config, core
from remediator.core import RunIdentity, rerun_gate
from remediator.jobtypes import airflow_task
from remediator.jobtypes.spark import JOB_TYPE as SPARK
from remediator.jobtypes.spark import airflow_log

LOGS = pathlib.Path(__file__).parent / "fixtures" / "task_logs"
ORDERS = "lake.sales.orders"
CONFLICT = {"error_code": "commit_conflict", "failure_mode": "commit_failed"}


@pytest.fixture(autouse=True)
def defaults(monkeypatch):
    """The shipped defaults, whatever this machine's environment or .env says."""
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ())


def declare(world, job, safe, dataset=ORDERS):
    world["ledger"].declare(RunIdentity(job, "r1", 1, scheduler="test"), dataset, safe)


def last(world):
    return world["ledger"].decisions[-1]


# ---------------------------------------------------------------- the gate

def test_a_safe_job_is_rerun():
    assert rerun_gate("yes", "retry", CONFLICT, None) == (None, None, None)


def test_an_unsafe_job_is_not_rerun_and_the_reason_says_why():
    why, code, note = rerun_gate("no", "retry_after", CONFLICT, None)
    assert code == "declared_unsafe" and note is None
    assert why.startswith("re-run refused: an output of this job is declared rerun_safe=no")
    assert "commit_conflict may have left a partial write" in why
    assert "the rule's action was retry_after" in why


def test_an_undeclared_job_is_rerun_by_default():
    assert rerun_gate("unknown", "adjust", CONFLICT, None) == (None, None, None)


@pytest.mark.parametrize("setting", ["escalate", "alow", ""])
def test_an_undeclared_job_is_refused_when_the_setting_is_anything_but_allow(setting):
    why, code, note = rerun_gate("unknown", "retry", CONFLICT, None, unknown=setting)
    assert code == "not_declared_safe" and note is None
    assert "not declared re-run safe" in why and f"REMEDIATOR_RERUN_UNKNOWN={setting}" in why


def test_the_setting_does_not_loosen_a_declared_no():
    assert rerun_gate("no", "retry", CONFLICT, None, unknown="allow")[1] == "declared_unsafe"


@pytest.mark.parametrize("safety, setting", [("no", "allow"), ("unknown", "escalate")])
def test_an_attempt_that_wrote_nothing_is_rerun_and_the_decision_notes_it(safety, setting):
    why, code, note = rerun_gate(safety, "retry_after", {"error_code": "quota_exceeded"},
                                 "no driver pod was created", unknown=setting)
    assert (why, code) == (None, None)
    assert note == f"re-run safety is '{safety}', but no driver pod was created: nothing was written"


def test_an_error_type_the_owner_listed_is_taken_as_write_free():
    why, code, note = rerun_gate("no", "retry_after", CONFLICT, None,
                                 no_write_errors=("commit_conflict",))
    assert why is None and "commit_conflict is listed in REMEDIATOR_NO_WRITE_ERRORS" in note
    assert rerun_gate("no", "retry", {"error_code": "pod_evicted"}, None,
                      no_write_errors=("commit_conflict",))[1] == "declared_unsafe"


def test_the_settings_are_read_from_the_environment(monkeypatch):
    import importlib
    monkeypatch.setenv("REMEDIATOR_RERUN_UNKNOWN", " Escalate ")
    monkeypatch.setenv("REMEDIATOR_NO_WRITE_ERRORS", "commit_conflict, quota_exceeded,")
    try:
        importlib.reload(config)
        assert config.RERUN_UNKNOWN == "escalate"
        assert config.NO_WRITE_ERRORS == ("commit_conflict", "quota_exceeded")
    finally:
        monkeypatch.undo()
        importlib.reload(config)


# ---------------------------------------------------------------- did the attempt write?

@pytest.mark.parametrize("fixture, why", [
    ("image_pull_backoff", "the driver pod never started"),
    ("driver_unschedulable", "the driver pod never started"),
    ("quota_exceeded", "no driver pod was created"),
    # The driver ran: nothing says what it wrote before it failed.
    ("commit_conflict", None), ("iceberg_commit_conflict", None), ("executor_evicted", None),
    ("udf_oom_killed", None), ("s3_slowdown", None), ("path_not_found", None),
])
def test_only_an_attempt_whose_driver_never_ran_wrote_nothing(evidence, fixture, why):
    ev = evidence(fixture)
    assert SPARK.nothing_written(ev, SPARK.classify(ev)) == why


def test_a_missing_driver_pod_proves_nothing_once_the_application_existed(evidence):
    """The pod of a job that ran can be gone by the time it is judged."""
    ev = evidence("quota_exceeded")
    ev["spark_app_id"] = "spark-0123"
    assert SPARK.nothing_written(ev, {}) is None


def test_executors_that_cannot_start_do_not_prove_the_driver_wrote_nothing(evidence):
    ev = evidence("image_pull_backoff")
    ev["driver"].update(phase="Running", waiting_reason=None)
    assert SPARK.nothing_written(ev, {}) is None


@pytest.fixture
def logdir(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))

    def put(fixture):
        name = "dag_id=d/run_id=r/task_id=t/attempt=1.log"
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(LOGS / f"{fixture}.log", tmp_path / name)
        return name
    return put


@pytest.mark.parametrize("fixture, why", [
    ("api_unreachable", "the task body never ran"),
    ("submit_rc2_commit", None), ("submit_rc3", None), ("guard_candidate_cap", None)])
def test_a_spark_task_whose_body_never_ran_wrote_nothing(logdir, fixture, why):
    ev = airflow_log.collect(logdir(fixture))
    assert SPARK.nothing_written(ev, SPARK.classify(ev)) == why


@pytest.mark.parametrize("fixture, why", [
    ("plain/api_refused", "the task body never ran"),
    ("plain/connection_refused", None), ("plain/http_read_timeout", None)])
def test_a_plain_task_whose_body_never_ran_wrote_nothing(logdir, fixture, why):
    ev = airflow_task.collect(logdir(fixture))
    assert airflow_task.JOB_TYPE.nothing_written(ev, airflow_task.classify(ev)) == why


# ---------------------------------------------------------------- the flow

@pytest.mark.parametrize("fixture, rule_action", [
    ("commit_conflict", "retry_after"), ("executor_evicted", "retry"), ("skew_agg", "adjust")])
def test_a_job_declared_unsafe_is_escalated_instead_of_rerun(world, fixture, rule_action):
    declare(world, "orders", "no")
    _, submitted, d = world["play"]("orders", "r1", {1: fixture, 2: None})
    assert (d.action, d.retry, d.applied, d.delay_s) == ("escalate", False, None, None)
    assert d.reason.startswith("re-run refused: an output of this job is declared rerun_safe=no")
    assert f"the rule's action was {rule_action}" in d.reason
    assert len(submitted) == 1                                    # no second attempt
    led = world["ledger"]
    row = last(world)
    assert (row["action"], row["rerun_safe"], row["rerun_refused"], row["candidate_id"]) == (
        "escalate", "no", "declared_unsafe", None)
    assert led.outcomes[row["decision_id"]] == "not_run"
    assert led.overrides == []                                    # an adjust wrote nothing
    f = led.failures[0]
    assert (f["decision"], f["decision_reason"]) == ("escalate", d.reason)
    # The rule's own answer is kept as a candidate, marked with why it may not run.
    assert (led.candidates[0]["kind"], led.candidates[0]["eligible"]) == (rule_action, False)
    assert led.candidates[0]["ineligible_reason"] == d.reason


def test_one_unsafe_output_among_safe_ones_decides(world):
    declare(world, "orders", "yes")
    declare(world, "orders", "no", dataset="lake.sales.audit")
    _, _, d = world["play"]("orders", "r1", {1: "executor_evicted"})
    assert d.action == "escalate" and last(world)["rerun_refused"] == "declared_unsafe"


def test_a_job_declared_safe_is_rerun(world):
    declare(world, "orders", "yes")
    _, _, d = world["play"]("orders", "r1", {1: "executor_evicted", 2: None})
    assert d is None
    first = world["ledger"].decisions[0]
    assert (first["action"], first["reason"], first["rerun_safe"], first["rerun_refused"]) == (
        "retry", "retrying as-is", "yes", None)


def test_an_undeclared_job_is_rerun_as_before_and_the_decision_says_unknown(world):
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert d is None and len(submitted) == 2
    first = world["ledger"].decisions[0]
    assert (first["action"], first["reason"], first["rerun_safe"], first["rerun_refused"]) == (
        "adjust", "retrying with the adjustment", "unknown", None)


def test_an_undeclared_job_is_escalated_when_the_owner_says_so(world, monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert d.action == "escalate" and len(submitted) == 1
    assert "not declared re-run safe" in d.reason
    assert (last(world)["rerun_safe"], last(world)["rerun_refused"]) == (
        "unknown", "not_declared_safe")
    assert world["ledger"].overrides == []


def test_a_job_declared_safe_is_rerun_under_the_strict_setting(world, monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    declare(world, "orders", "yes")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == "retry_after" and last(world)["rerun_refused"] is None


def test_a_submit_that_was_refused_is_rerun_even_for_an_unsafe_job(world):
    """quota_exceeded at submission: no driver pod, nothing can have been written."""
    declare(world, "orders", "no")
    _, _, d = world["play"]("orders", "r1", {1: "quota_exceeded"})
    assert (d.action, d.retry, d.delay_s) == ("retry_after", True, 300)
    assert d.reason == ("retrying as-is after 300s (re-run safety is 'no', but no driver pod "
                        "was created: nothing was written)")
    row = last(world)
    assert (row["rerun_safe"], row["rerun_refused"]) == ("no", None)
    assert world["ledger"].outcomes[row["decision_id"]] == "pending"
    assert world["ledger"].candidates[0]["eligible"] is True


def test_the_listed_error_type_is_rerun_for_an_unsafe_job(world, monkeypatch):
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("commit_conflict",))
    declare(world, "orders", "no")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == "retry_after"
    assert "commit_conflict is listed in REMEDIATOR_NO_WRITE_ERRORS" in d.reason


@pytest.mark.parametrize("fixture", ["image_pull_backoff", "commit_state_unknown", "ansi_error"])
def test_a_rule_that_escalates_keeps_its_own_reason(world, fixture):
    """Nothing would be re-run, so re-run safety is not the reason and not a refusal."""
    declare(world, "orders", "no")
    _, _, d = world["play"]("orders", "r1", {1: fixture})
    assert d.action == "escalate" and "re-run refused" not in d.reason
    assert (last(world)["rerun_safe"], last(world)["rerun_refused"]) == ("no", None)


def test_another_stop_condition_is_said_first(world):
    """At the attempt cap the reason is the cap: no re-run was left to refuse."""
    declare(world, "orders", "no")
    script = {1: "quota_exceeded", 2: "quota_exceeded", 3: "executor_evicted"}
    _, _, d = world["play"]("orders", "r1", script)
    assert d.action == "escalate" and "maximum of 3 attempts" in d.reason
    assert last(world)["rerun_refused"] is None


def test_safety_that_cannot_be_read_is_taken_as_unknown(world, monkeypatch):
    declare(world, "orders", "no")

    def broken(conn, job_id, at):
        raise RuntimeError("relation job_output does not exist")
    monkeypatch.setattr(world["ledger"], "rerun_safety", broken)
    _, _, d = world["play"]("orders", "r1", {1: "executor_evicted"})
    assert d.action == "retry"
    assert last(world)["rerun_safe"] is None                      # not seen, not guessed
    assert any("could not read re-run safety" in line for line in world["log"])
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    _, _, d = world["play"]("orders", "r2", {1: "executor_evicted"})
    assert d.action == "escalate" and last(world)["rerun_refused"] == "not_declared_safe"


def test_judging_the_refused_failure_again_returns_the_same_decision(world):
    declare(world, "orders", "no")
    jt, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    again = core.judge(RunIdentity("orders", "r1", 1, scheduler="test"), log=lambda m: None,
                       jev_client=None)
    assert (again.decision_id, again.action, again.reason) == (d.decision_id, "escalate", d.reason)
    assert len(world["ledger"].decisions) == 1


def test_observe_records_the_refusal_too(world, monkeypatch, evidence):
    from remediator import jobtypes
    from tests.conftest import FixtureJobType
    declare(world, "orders", "no")
    jt = FixtureJobType(evidence, {1: "skew_agg"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("orders", "r1", 1, scheduler="test")
    jt.submit(run, {})
    core.observe(run, log=lambda m: None)
    row = last(world)
    assert (row["action"], row["mode"], row["rerun_refused"]) == (
        "escalate", "observe", "declared_unsafe")
