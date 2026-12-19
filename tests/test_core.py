"""The core: stop conditions, and the judge / overrides / record flow.

The flow tests replace the database with an in-memory ledger and the cluster with a
job type that serves the JSON fixtures (both in conftest.py), so a whole run (fail,
adjust, fail, adjust, succeed) is played without either.
"""
import dataclasses

import pytest

from remediator import core, jobtypes
from remediator.core import RunIdentity, stop_reason
from remediator.errors import NoRunIdentity
from remediator.jobtypes.spark import JOB_TYPE as SPARK
from tests.conftest import FixtureJobType

HEAP = {"error_code": "heap", "failure_mode": "generic_heap"}
SUG = {"suggest_path": "executor.memory", "suggest_from": "640m", "suggest_to": "1g"}
never_blocked = lambda cfg, path, value: None


# ---------------------------------------------------------------- stop_reason

def test_retry_when_nothing_stops_it():
    assert stop_reason(1, HEAP, SUG, {}, None, never_blocked) is None


def test_stop_at_the_attempt_cap():
    assert stop_reason(3, HEAP, SUG, {}, None, never_blocked) == "reached the maximum of 3 attempts"
    assert stop_reason(2, HEAP, SUG, {}, None, never_blocked, max_tries=2) is not None
    assert stop_reason(3, HEAP, SUG, {}, None, never_blocked, max_tries=5) is None


def test_stop_without_a_suggestion_gives_its_reason():
    sug = {"no_suggest_reason": "executor.memory has reached its ceiling of 1536m"}
    assert stop_reason(1, HEAP, sug, {}, None, never_blocked) == sug["no_suggest_reason"]


def test_stop_when_the_job_type_says_the_value_cannot_run():
    seen = []

    def blocked(cfg, path, value):
        seen.append((path, value))
        return "does not fit"
    assert stop_reason(1, HEAP, SUG, {"conf": {}}, None, blocked) == "does not fit"
    assert seen == [("executor.memory", "1g")]


def test_capacity_is_not_checked_when_there_is_nothing_to_apply():
    def blocked(cfg, path, value):
        raise AssertionError("must not be called")
    stop_reason(3, HEAP, SUG, {}, None, blocked)
    stop_reason(1, HEAP, {"no_suggest_reason": "x"}, {}, None, blocked)


def test_stop_when_the_same_suggestion_comes_back():
    prev = {"error_code": "heap", "suggest_path": "executor.memory", "suggest_to": "1g"}
    assert "no progress" in stop_reason(2, HEAP, SUG, {}, prev, never_blocked)


def test_same_cause_with_a_further_step_is_progress():
    prev = {"error_code": "heap", "suggest_path": "executor.memory", "suggest_to": "640m"}
    assert stop_reason(2, HEAP, SUG, {}, prev, never_blocked) is None
    other = {"error_code": "driver", "suggest_path": "executor.memory", "suggest_to": "1g"}
    assert stop_reason(2, HEAP, SUG, {}, other, never_blocked) is None


def test_escalate_stops_with_the_rules_reason_even_at_the_attempt_cap():
    sug = {"action": "escalate", "no_suggest_reason": "needs a human"}
    assert stop_reason(1, HEAP, sug, {}, None, never_blocked) == "needs a human"
    assert stop_reason(3, HEAP, sug, {}, None, never_blocked) == "needs a human"


@pytest.mark.parametrize("sug", [{"action": "retry"}, {"action": "retry_after", "delay_s": 60}])
def test_as_is_retries_are_capped_per_run(sug):
    code = {"error_code": "commit_conflict"}

    def blocked(cfg, path, value):
        raise AssertionError("nothing is applied, so nothing is checked")
    assert stop_reason(1, code, sug, {}, None, blocked, max_tries=9) is None
    assert stop_reason(2, code, sug, {}, None, blocked, max_tries=9, asis_retries=1) is None
    why = stop_reason(3, code, sug, {}, None, blocked, max_tries=9, asis_retries=2)
    assert why == "commit_conflict: already re-run as-is 2 time(s) in this run (cap 2): not transient"
    assert stop_reason(3, code, sug, {}, None, blocked, max_tries=9, asis_retries=2,
                       max_asis=5) is None
    assert stop_reason(3, code, sug, {}, None, blocked) == "reached the maximum of 3 attempts"


def test_a_rules_own_cap_wins_over_the_global_one():
    code = {"error_code": "auth_expired"}
    sug = {"action": "retry", "max_retries": 1}
    assert stop_reason(1, code, sug, {}, None, never_blocked, max_tries=9) is None
    assert "cap 1" in stop_reason(2, code, sug, {}, None, never_blocked, max_tries=9,
                                  asis_retries=1)
    never = {"action": "retry", "max_retries": 0}
    assert "cap 0" in stop_reason(1, code, never, {}, None, never_blocked)


def test_the_same_as_is_retry_twice_is_not_called_no_progress():
    prev = {"error_code": "commit_conflict", "suggest_path": None, "suggest_to": None}
    assert stop_reason(2, {"error_code": "commit_conflict"}, {"action": "retry"}, {}, prev,
                       never_blocked, asis_retries=1) is None


def test_decision_retry_is_false_exactly_for_escalate():
    assert core.Decision(False, "x").action == "escalate"
    assert core.Decision(True, "x").action == "retry"
    assert core.Decision(True, "x", applied={"a": "1"}).action == "adjust"
    assert core.Decision(True, "x", action="retry_after", delay_s=60).delay_s == 60


# ---------------------------------------------------------------- identity

def test_spark_unit_name_is_stable_and_per_attempt():
    run = RunIdentity("udf_oom_killed", "manual__2026-11-20T00:00:00+00:00", 2)
    assert SPARK.unit_name(run) == "udf-oom-killed-a1059976-t2"
    assert SPARK.unit_name(dataclasses.replace(run, attempt=3)).endswith("-t3")
    assert SPARK.unit_name(dataclasses.replace(run, run_key="other")) != SPARK.unit_name(run)


def test_spark_unit_name_covers_the_whole_identity():
    """The same job name in another DAG, deployment, map index or generation must not
    submit under the same prefix."""
    run = RunIdentity("load", "r1", 1, scheduler="airflow:a", workflow_id="dag_a", task_id="run")
    others = [dataclasses.replace(run, **change) for change in (
        {"workflow_id": "dag_b"}, {"scheduler": "airflow:b"}, {"task_id": "other"},
        {"map_index": 0}, {"map_index": 1}, {"generation": 1})]
    assert len({SPARK.unit_name(r) for r in [run, *others]}) == len(others) + 1


@pytest.mark.parametrize("key", [None, "", "unknown"])
def test_a_run_without_an_id_is_not_judged_and_shares_nothing(world, key):
    run = RunIdentity("partitions_8", key, 1)
    assert not run.identified
    lines = []
    assert core.overrides_for(run, log=lines.append) == {}
    assert "no run id" in lines[0]
    core.record_attempt(run, {}, True)
    with pytest.raises(NoRunIdentity):
        core.judge(run)
    led = world["ledger"]
    assert (led.jobs, led.job_runs, led.attempts, led.failures) == ({}, {}, {}, [])


def test_unknown_job_type():
    with pytest.raises(KeyError, match="unknown job type 'flink'"):
        jobtypes.get("flink")


# ---------------------------------------------------------------- the flow

ARROW = "conf.spark.sql.execution.arrow.maxBytesPerBatch"
PARTITIONS = "conf.spark.sql.shuffle.partitions"


def test_same_lever_moves_one_step_per_attempt(world):
    """udf_oom_killed as in infra/airflow/README.md: 1g -> 256m -> 64m, then success."""
    _, submitted, decision = world["play"](
        "udf_oom_killed", "r1", {1: "udf_oom_killed", 2: "udf_oom_killed", 3: None})
    assert submitted == [{}, {ARROW: "256m"}, {ARROW: "64m"}]
    assert decision is None


def test_decision_carries_the_one_changed_setting(world):
    _, _, d = world["play"]("partitions_8", "r1", {1: "partitions_8"})
    assert d == core.Decision(True, "retrying with the adjustment", "skew_partition", 1,
                              {PARTITIONS: "200"}, "adjust", None, decision_id=1)
    assert world["ledger"].failures[0]["decision"] == "adjust"


def test_a_second_lever_keeps_the_first(world):
    """Two different causes in one run: both settings reach the third attempt."""
    _, submitted, _ = world["play"](
        "job", "r1", {1: "partitions_8", 2: "jdbc_single_partition", 3: None})
    assert submitted[1] == {PARTITIONS: "200"}
    assert submitted[2] == {PARTITIONS: "200", "env.JDBC_NUM_PARTITIONS": "4"}


def test_non_retryable_failure_stops_at_once_and_writes_nothing(world):
    _, submitted, d = world["play"]("ansi_error", "r1", {1: "ansi_error", 2: None})
    assert (d.retry, d.action, d.error_code, d.applied) == (
        False, "escalate", "non_resource", None)
    assert d.reason == ("non_resource is not re-run: no setting or retry fixes it, "
                        "it needs a human (escalate)")
    assert submitted == [{}] and world["ledger"].overrides == []
    [failure] = world["ledger"].failures
    assert (failure["action"], failure["decision"], failure["decision_reason"]) == (
        "escalate", "escalate", d.reason)


def test_stops_at_the_attempt_cap(world):
    _, submitted, d = world["play"](
        "partitions_8", "r1", {1: "partitions_8", 2: "partitions_8", 3: "partitions_8", 4: None})
    assert len(submitted) == 3
    assert (d.retry, d.action, d.reason) == (
        False, "escalate", "reached the maximum of 3 attempts")
    # The rule still said adjust; the stop condition is what escalated it.
    last = world["ledger"].failures[-1]
    assert (last["action"], last["decision"]) == ("adjust", "escalate")


def test_blocked_value_stops_and_is_not_written(world):
    _, _, d = world["play"]("partitions_8", "r1", {1: "partitions_8", 2: None},
                            blocked=lambda path, value: f"{path}={value} does not fit")
    assert (d.retry, d.reason) == (False, f"{PARTITIONS}=200 does not fit")
    assert world["ledger"].overrides == []


def test_override_of_a_run_that_stopped_is_not_applied_to_the_next_run(world):
    world["play"]("partitions_8", "monday", {1: "partitions_8", 2: "partitions_8", 3: "partitions_8"})
    assert world["ledger"].overrides, "the stopped run did write overrides"
    _, submitted, _ = world["play"]("partitions_8", "tuesday", {1: None})
    assert submitted == [{}]


def test_override_of_a_run_that_succeeded_is_applied_to_the_next_run(world):
    world["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    _, submitted, _ = world["play"]("partitions_8", "tuesday", {1: None})
    assert submitted == [{PARTITIONS: "200"}]


def test_next_run_steps_on_from_the_verified_value(world):
    world["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    _, submitted, _ = world["play"]("partitions_8", "tuesday", {1: "partitions_8", 2: None})
    assert submitted == [{PARTITIONS: "200"}, {PARTITIONS: "400"}]
    _, submitted, _ = world["play"]("partitions_8", "wednesday", {1: None})
    assert submitted == [{PARTITIONS: "400"}]


def test_overrides_are_kept_per_job(world):
    world["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    _, submitted, _ = world["play"]("another_job", "monday", {1: None})
    assert submitted == [{}]


def test_runs_record_what_they_ran_with_and_the_failure_they_respond_to(world):
    jt, _, _ = world["play"]("partitions_8", "r1", {1: "partitions_8", 2: None})
    led = world["ledger"]
    first, second = led.attempt_of("partitions_8", "r1", 1), led.attempt_of("partitions_8", "r1", 2)
    assert (first["state"], first["settings"], first["decision_id"]) == ("FAILED", {}, None)
    assert (second["state"], second["settings"], second["decision_id"]) == (
        "COMPLETED", {PARTITIONS: "200"}, 1)
    assert second["run"].scheduler == "test" and second["core_hours"] is not None
    assert second["unit"]["name"] == "partitions_8-r1-t2"


def test_no_job_found_stops(world, monkeypatch, evidence):
    jt = FixtureJobType(evidence, {})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    d = core.judge(RunIdentity("ghost", "r1", 1))
    assert (d.retry, d.reason) == (False, "no spark job found for ghost-r1-t1")


def test_an_unjudged_earlier_attempt_is_picked_up(world, monkeypatch, evidence):
    """Attempt 1's worker died before judging; attempt 2 stores its failure first."""
    jt = FixtureJobType(evidence, {1: "partitions_8", 2: None})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    jt.submit(RunIdentity("partitions_8", "r1", 1), {})
    lines = []
    core.overrides_for(RunIdentity("partitions_8", "r1", 2), log=lines.append)
    stored = world["ledger"].failures
    assert [(f["app_name"], f["error_code"], f["run"].attempt) for f in stored] == [
        ("partitions_8-r1-t1", "skew_partition", 1)]
    assert any("safety net" in line for line in lines)
    core.overrides_for(RunIdentity("partitions_8", "r1", 2), log=lines.append)
    assert len(world["ledger"].failures) == 1


# ---------------------------------------------------------------- flows without a setting

def test_transient_failure_is_rerun_as_is(world):
    _, submitted, d = world["play"]("orders_daily", "r1", {1: "catalog_unavailable", 2: None})
    assert submitted == [{}, {}] and d is None
    led = world["ledger"]
    assert led.overrides == []
    assert (led.failures[0]["action"], led.failures[0]["decision"]) == ("retry", "retry")
    # The second attempt still executes the decision that re-ran it.
    assert led.attempt_of("orders_daily", "r1", 2)["decision_id"] == 1


def test_retry_decision(world):
    _, _, d = world["play"]("orders_daily", "r1", {1: "catalog_unavailable"})
    assert d == core.Decision(True, "retrying as-is", "catalog_unavailable", 1, None, "retry",
                              None, decision_id=1)


def test_retry_after_carries_the_rules_delay(world):
    _, _, d = world["play"]("orders_daily", "r1", {1: "quota_exceeded"})
    assert d == core.Decision(True, "retrying as-is after 300s", "quota_exceeded", 1, None,
                              "retry_after", 300, decision_id=1)


def test_a_rules_retry_cap_escalates_the_second_time(world):
    """auth_expired is re-run once: a fresh token refused again is not an expiry."""
    _, submitted, d = world["play"](
        "orders_daily", "r1", {1: "auth_expired", 2: "auth_expired", 3: None})
    assert len(submitted) == 2
    assert (d.retry, d.action) == (False, "escalate")
    assert d.reason == ("auth_expired: already re-run as-is 1 time(s) in this run (cap 1): "
                        "not transient")
    assert [f["decision"] for f in world["ledger"].failures] == ["retry", "escalate"]


def test_as_is_retries_end_at_the_attempt_cap(world):
    _, submitted, d = world["play"]("orders_daily", "r1", dict.fromkeys((1, 2, 3, 4), "s3_slowdown"))
    assert len(submitted) == 3
    assert (d.action, d.reason) == ("escalate", "reached the maximum of 3 attempts")


@pytest.mark.parametrize("fixture", ["class_not_found", "schema_mismatch", "commit_state_unknown",
                                     "image_pull_backoff", "driver_unschedulable"])
def test_escalated_types_are_not_rerun(world, fixture):
    _, submitted, d = world["play"]("orders_daily", "r1", {1: fixture, 2: None})
    assert submitted == [{}]
    assert (d.retry, d.action, d.applied, d.delay_s) == (False, "escalate", None, None)
    assert "needs a human" in d.reason


def test_an_as_is_retry_keeps_the_settings_adjusted_before_it(world):
    _, submitted, d = world["play"]("job", "r1", {1: "partitions_8", 2: "commit_conflict", 3: None})
    assert submitted == [{}, {PARTITIONS: "200"}, {PARTITIONS: "200"}] and d is None
    assert world["ledger"].attempt_of("job", "r1", 3)["decision_id"] == 2
    _, submitted, _ = world["play"]("job", "r2", {1: None})
    assert submitted == [{PARTITIONS: "200"}]              # verified by the run that succeeded


# ---------------------------------------------------------------- identity in the flow

def test_the_same_job_name_in_two_dags_shares_neither_overrides_nor_history(world):
    world["play"]("load", "r1", {1: "partitions_8", 2: None}, workflow_id="dag_a", task_id="run")
    _, submitted, _ = world["play"]("load", "r2", {1: None}, workflow_id="dag_a", task_id="run")
    assert submitted == [{PARTITIONS: "200"}]              # the same job: verified setting
    _, submitted, _ = world["play"]("load", "r2", {1: None}, workflow_id="dag_b", task_id="run")
    assert submitted == [{}]                               # the same name, another job
    assert len(world["ledger"].jobs) == 2


def test_two_map_indexes_of_one_run_are_judged_apart(world):
    kw = dict(workflow_id="dag_a", task_id="run")
    _, _, a = world["play"]("load", "r1", {1: "auth_expired"}, map_index=0, **kw)
    _, _, b = world["play"]("load", "r1", {1: "auth_expired"}, map_index=1, **kw)
    # auth_expired is re-run once per run; the other map index has its own count.
    assert (a.action, b.action) == ("retry", "retry")
    assert len(world["ledger"].job_runs) == 2 and len(world["ledger"].jobs) == 1


# ---------------------------------------------------------------- decisions and outcomes

def test_judging_the_same_failure_twice_returns_the_first_decision(world):
    jt, _, first = world["play"]("partitions_8", "r1", {1: "partitions_8"})
    led = world["ledger"]
    before = (len(led.failures), len(led.decisions), len(led.overrides), len(led.candidates))
    again = core.judge(RunIdentity("partitions_8", "r1", 1, scheduler="test"), log=lambda m: None)
    assert again == first and again.decision_id == 1
    assert (len(led.failures), len(led.decisions), len(led.overrides), len(led.candidates)) == before


def test_a_decision_lost_to_another_call_returns_that_decision(world, monkeypatch):
    """Two workers judge one failure; the second finds the first's decision at the insert."""
    led = world["ledger"]
    real = led.decide

    def raced(conn, failure_id, d):
        real(conn, failure_id, {**d, "action": "escalate", "reason": "the other worker",
                                "override": None})
        return real(conn, failure_id, d)
    monkeypatch.setattr(led, "decide", raced)
    _, _, d = world["play"]("partitions_8", "r1", {1: "partitions_8"})
    assert (d.retry, d.action, d.reason, d.applied) == (False, "escalate", "the other worker", None)
    assert len(led.decisions) == 1 and led.overrides == []


def test_outcomes_are_states_separate_from_results(world):
    led = world["ledger"]
    world["play"]("a", "r1", {1: "partitions_8", 2: None})                  # adjust, then success
    world["play"]("b", "r1", {1: "commit_conflict", 2: "commit_conflict", 3: "s3_slowdown"})
    world["play"]("c", "r1", {1: "ansi_error"})                         # escalated at once
    by_job = {}
    for d in led.decisions:
        by_job.setdefault(d["run"].job, []).append((d["action"], led.outcomes[d["decision_id"]]))
    assert by_job == {
        "a": [("adjust", "succeeded")],
        # the retry met the same error; that retry met another one; the cap then escalated
        "b": [("retry_after", "failed_same"), ("retry_after", "failed_other"),
              ("escalate", "not_run")],
        "c": [("escalate", "not_run")]}


def test_a_decision_nobody_executed_stays_pending(world):
    world["play"]("orders_daily", "r1", {1: "commit_conflict"})        # the run ends here
    led = world["ledger"]
    assert led.outcomes == {1: "pending"}
    assert led.history_counts(led, 1, "commit_conflict", None) == {}   # pending is no result


def test_the_attempt_records_every_setting_it_ran_with(world):
    """A second lever: the third attempt's row holds both settings, not only the last."""
    world["play"]("job", "r1", {1: "partitions_8", 2: "jdbc_single_partition", 3: None})
    third = world["ledger"].attempt_of("job", "r1", 3)
    assert third["settings"] == {PARTITIONS: "200", "env.JDBC_NUM_PARTITIONS": "4"}
    assert third["decision_id"] == 2


def test_the_safety_net_stores_but_does_not_decide(world, monkeypatch, evidence):
    jt = FixtureJobType(evidence, {1: "commit_conflict", 2: None})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    jt.submit(RunIdentity("orders", "r1", 1), {})
    core.overrides_for(RunIdentity("orders", "r1", 2), log=lambda m: None)
    led = world["ledger"]
    assert len(led.failures) == 1
    assert (led.decisions, led.candidates, led.judgments) == ([], [], [])
    assert led.attempt_of("orders", "r1", 2)["decision_id"] is None    # nothing to execute


# ---------------------------------------------------------------- commit_conflict grouping

T0 = "2026-11-20T03:00:00Z"
T4 = "2026-11-20T03:04:00Z"
T8 = "2026-11-20T03:08:00Z"


def writers(world, *jobs):
    for job in jobs:
        world["ledger"].declare(RunIdentity(job, "r1", 1, scheduler="test"), "lake.sales.orders")


def test_commit_conflicts_on_one_declared_target_alert_once(world):
    writers(world, "writer_a", "writer_b", "writer_c")
    play = world["play"]
    _, _, a = play("writer_a", "r1", {1: "commit_conflict"}, failed_at=T0)
    _, _, b = play("writer_b", "r1", {1: "commit_conflict"}, failed_at=T4)
    _, _, c = play("writer_c", "r1", {1: "commit_conflict"}, failed_at=T8)
    assert (a.incident_id, a.alert) == (None, True)        # the first has nothing before it
    assert (b.incident_id, b.alert) == (1, True)           # the group's one alert
    assert (c.incident_id, c.alert) == (1, False)          # already reported
    [inc] = world["ledger"].incidents
    assert (inc["members"], inc["status"], inc["confidence"]) == ({1, 2, 3}, "suspected", 0.667)
    assert sum("ALERT incident 1" in line for line in world["log"]) == 1
    # The group changes no decision: every writer is still re-run by its rule.
    assert [d.action for d in (a, b, c)] == ["retry_after"] * 3


def test_no_group_without_a_declared_shared_target(world):
    writers(world, "writer_a")
    play = world["play"]
    play("writer_a", "r1", {1: "commit_conflict"}, failed_at=T0)
    _, _, b = play("writer_b", "r1", {1: "commit_conflict"}, failed_at=T4)   # not declared
    assert (b.incident_id, b.alert) == (None, True) and world["ledger"].incidents == []


def test_a_failure_outside_the_window_or_in_the_future_is_not_grouped(world):
    writers(world, "writer_a", "writer_b", "writer_c")
    play = world["play"]
    play("writer_a", "r1", {1: "commit_conflict"}, failed_at="2026-11-20T02:49:00Z")   # 11 min before
    play("writer_c", "r1", {1: "commit_conflict"}, failed_at=T8)                       # after b
    _, _, b = play("writer_b", "r1", {1: "commit_conflict"}, failed_at=T0)
    assert b.incident_id is None and world["ledger"].incidents == []


def test_other_error_types_are_not_grouped(world):
    writers(world, "writer_a", "writer_b")
    play = world["play"]
    play("writer_a", "r1", {1: "s3_slowdown"}, failed_at=T0)
    _, _, b = play("writer_b", "r1", {1: "s3_slowdown"}, failed_at=T4)
    assert b.incident_id is None and world["ledger"].incidents == []


def test_a_grouping_error_does_not_stop_the_judgment(world, monkeypatch):
    def broken(*a, **k):
        raise RuntimeError("database went away")
    monkeypatch.setattr(world["ledger"], "group_commit_conflict", broken)
    _, _, d = world["play"]("writer_a", "r1", {1: "commit_conflict"})
    assert (d.action, d.incident_id) == ("retry_after", None)
    assert any("could not group" in line for line in world["log"])
