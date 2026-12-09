"""The core: stop conditions, and the judge / overrides / record flow.

The flow tests replace the database with an in-memory ledger and the cluster with a
job type that serves the JSON fixtures, so a whole run (fail, adjust, fail, adjust,
succeed) is played without either.
"""
import dataclasses

import pytest

from remediator import core, jobtypes, rules
from remediator.core import RunIdentity, stop_reason
from remediator.jobtypes.spark import JOB_TYPE as SPARK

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
    assert SPARK.unit_name(run) == "udf-oom-killed-2ff67aee-t2"
    assert SPARK.unit_name(dataclasses.replace(run, attempt=3)).endswith("-t3")
    assert SPARK.unit_name(dataclasses.replace(run, run_key="other")) != SPARK.unit_name(run)


def test_unknown_job_type():
    with pytest.raises(KeyError, match="unknown job type 'flink'"):
        jobtypes.get("flink")


# ---------------------------------------------------------------- the flow

class FakeLedger:
    """An in-memory stand-in for ledger.py with the same override semantics."""

    def __init__(self):
        self.failures, self.overrides, self.runs, self.clock = [], [], {}, 0

    def connect(self):
        return self

    def close(self):
        pass

    def store_failure(self, conn, ev, cls, sug, run=None, details=None, job_type="spark"):
        if self.is_stored(conn, ev["app_name"]):
            return None
        self.failures.append({"app_name": ev["app_name"], "run": run, **cls, **sug})
        return len(self.failures)

    def is_stored(self, conn, app_name):
        return any(f["app_name"] == app_name for f in self.failures)

    def previous_attempt(self, conn, run):
        for f in reversed(self.failures):
            r = f["run"]
            if r and (r.job, r.run_key, r.attempt) == (run.job, run.run_key, run.attempt - 1):
                return {"error_code": f["error_code"], "suggest_path": f.get("suggest_path"),
                        "suggest_to": f.get("suggest_to"),
                        "failure_id": self.failures.index(f) + 1}
        return None

    def record_decision(self, conn, app_name, decision, reason):
        for f in self.failures:
            if f["app_name"] == app_name:
                f.update(decision=decision, decision_reason=reason)

    def asis_retries(self, conn, run):
        return sum(1 for f in self.failures
                   if f["run"] and (f["run"].job, f["run"].run_key) == (run.job, run.run_key)
                   and f["run"].attempt < run.attempt
                   and f.get("decision") in ("retry", "retry_after"))

    def read_overrides(self, conn, job, run_key):
        best = {}
        for o in self.overrides:
            if o["job"] != job or not (o["run_key"] == run_key or o["succeeded_at"]):
                continue
            rank = (o["run_key"] == run_key, o["succeeded_at"] or 0)
            if o["target_path"] not in best or rank > best[o["target_path"]][0]:
                best[o["target_path"]] = (rank, o)
        return [o for _, o in best.values()]

    def write_override(self, conn, job, run_key, path, value, failure_id):
        self.overrides = [o for o in self.overrides
                          if (o["job"], o["run_key"], o["target_path"]) != (job, run_key, path)]
        self.overrides.append({"job": job, "run_key": run_key, "target_path": path,
                               "value": value, "from_failure_id": failure_id,
                               "succeeded_at": None})

    def mark_overrides_succeeded(self, conn, job, run_key):
        self.clock += 1
        hit = [o for o in self.overrides
               if o["job"] == job and o["run_key"] == run_key and not o["succeeded_at"]]
        for o in hit:
            o["succeeded_at"] = self.clock
        return len(hit)

    def start_run(self, conn, run, run_id, applied, parent_failure_id):
        self.runs.setdefault(run_id, {}).update(
            run=run, applied=applied, parent=parent_failure_id, state="SUBMITTED")

    def record_run(self, conn, run, run_id, state, duration_s, core_hours):
        self.runs.setdefault(run_id, {"run": run, "applied": None, "parent": None}).update(
            state=state, core_hours=core_hours)


class FixtureJobType:
    """Spark's classification and levers, with evidence served from the fixtures.

    script: attempt number -> fixture name for a failed attempt, or None for success.
    Each attempt's evidence gets the settings it was submitted with merged in, the way
    a real resubmission would show them in the next CR.
    """

    name = "spark"
    classify = staticmethod(SPARK.classify)
    current_value = staticmethod(SPARK.current_value)
    usage = staticmethod(SPARK.usage)

    def __init__(self, evidence, script, blocked=None):
        self.evidence, self.script, self.submitted = evidence, script, {}
        self._blocked = blocked

    def unit_name(self, run):
        return f"{run.job}-{run.run_key}-t{run.attempt}"

    def submit(self, run, settings):
        self.submitted[self.unit_name(run)] = dict(settings)

    def find(self, run):
        name = self.unit_name(run)
        return name if name in self.submitted else None

    def collect(self, app_name):
        attempt = int(app_name.rsplit("-t", 1)[1])
        fixture = self.script[attempt]
        ev = self.evidence(fixture or "ansi_error")
        ev.update(app_name=app_name, run_id=app_name, state="FAILED" if fixture else "COMPLETED")
        cfg = ev["config"]
        for path, value in self.submitted[app_name].items():
            kind, _, key = path.partition(".")
            if kind in ("conf", "env"):
                cfg[kind][key] = value
            else:
                cfg[f"{kind}_{'overhead' if key == 'memoryOverhead' else key}"] = value
        return ev

    def blocked(self, cfg, path, value):
        return self._blocked(path, value) if self._blocked else None

    def store_details(self, cur, failure_id, ev):
        pass


@pytest.fixture
def world(monkeypatch, evidence, ruleset):
    """Wire core to a FakeLedger and a FixtureJobType; return a function that plays a run."""
    fake = FakeLedger()
    monkeypatch.setattr(core, "ledger", fake)
    monkeypatch.setattr(rules, "load", lambda conn, code: ruleset(code))
    state = {"ledger": fake}

    def play(job, run_key, script, blocked=None):
        """Run attempts as a scheduler adapter would until success or a stop.

        Returns:
            (job type, list of settings each attempt was submitted with, last Decision
            or None if the run succeeded).
        """
        jt = FixtureJobType(evidence, script, blocked)
        monkeypatch.setattr(jobtypes, "get", lambda name: jt)
        submitted, decision = [], None
        for attempt in sorted(script):
            run = RunIdentity(job, run_key, attempt, scheduler="test")
            settings = core.overrides_for(run, log=lambda m: None)
            jt.submit(run, settings)
            submitted.append(settings)
            ok = script[attempt] is None
            core.record_attempt(run, settings, ok, log=lambda m: None)
            if ok:
                return jt, submitted, None
            decision = core.judge(run, log=lambda m: None)
            if not decision.retry:
                break
        return jt, submitted, decision
    state["play"] = play
    return state


ARROW = "conf.spark.sql.execution.arrow.maxBytesPerBatch"
PARTITIONS = "conf.spark.sql.shuffle.partitions"


def test_same_lever_moves_one_step_per_attempt(world):
    """udf_oom_killed as in infra/airflow/README.md: 1g -> 256m -> 64m, then success."""
    _, submitted, decision = world["play"](
        "udf_oom_killed", "r1", {1: "udf_oom_killed", 2: "udf_oom_killed", 3: None})
    assert submitted == [{}, {ARROW: "256m"}, {ARROW: "64m"}]
    assert decision is None


def test_decision_carries_the_one_changed_setting(world):
    _, _, d = world["play"]("skew_agg", "r1", {1: "skew_agg"})
    assert d == core.Decision(True, "retrying with the adjustment", "skew_partition", 1,
                              {PARTITIONS: "200"}, "adjust", None)
    assert world["ledger"].failures[0]["decision"] == "adjust"


def test_a_second_lever_keeps_the_first(world):
    """Two different causes in one run: both settings reach the third attempt."""
    _, submitted, _ = world["play"](
        "job", "r1", {1: "skew_agg", 2: "jdbc_single_partition", 3: None})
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
        "skew_agg", "r1", {1: "skew_agg", 2: "skew_agg", 3: "skew_agg", 4: None})
    assert len(submitted) == 3
    assert (d.retry, d.action, d.reason) == (
        False, "escalate", "reached the maximum of 3 attempts")
    # The rule still said adjust; the stop condition is what escalated it.
    last = world["ledger"].failures[-1]
    assert (last["action"], last["decision"]) == ("adjust", "escalate")


def test_blocked_value_stops_and_is_not_written(world):
    _, _, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None},
                            blocked=lambda path, value: f"{path}={value} does not fit")
    assert (d.retry, d.reason) == (False, f"{PARTITIONS}=200 does not fit")
    assert world["ledger"].overrides == []


def test_override_of_a_run_that_stopped_is_not_applied_to_the_next_run(world):
    world["play"]("skew_agg", "monday", {1: "skew_agg", 2: "skew_agg", 3: "skew_agg"})
    assert world["ledger"].overrides, "the stopped run did write overrides"
    _, submitted, _ = world["play"]("skew_agg", "tuesday", {1: None})
    assert submitted == [{}]


def test_override_of_a_run_that_succeeded_is_applied_to_the_next_run(world):
    world["play"]("skew_agg", "monday", {1: "skew_agg", 2: None})
    _, submitted, _ = world["play"]("skew_agg", "tuesday", {1: None})
    assert submitted == [{PARTITIONS: "200"}]


def test_next_run_steps_on_from_the_verified_value(world):
    world["play"]("skew_agg", "monday", {1: "skew_agg", 2: None})
    _, submitted, _ = world["play"]("skew_agg", "tuesday", {1: "skew_agg", 2: None})
    assert submitted == [{PARTITIONS: "200"}, {PARTITIONS: "400"}]
    _, submitted, _ = world["play"]("skew_agg", "wednesday", {1: None})
    assert submitted == [{PARTITIONS: "400"}]


def test_overrides_are_kept_per_job(world):
    world["play"]("skew_agg", "monday", {1: "skew_agg", 2: None})
    _, submitted, _ = world["play"]("another_job", "monday", {1: None})
    assert submitted == [{}]


def test_runs_record_what_they_ran_with_and_the_failure_they_respond_to(world):
    jt, _, _ = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    runs = world["ledger"].runs
    first, second = runs["skew_agg-r1-t1"], runs["skew_agg-r1-t2"]
    assert (first["state"], first["applied"], first["parent"]) == ("FAILED", None, None)
    assert (second["state"], second["applied"], second["parent"]) == (
        "COMPLETED", {PARTITIONS: "200"}, 1)
    assert second["run"].scheduler == "test" and second["core_hours"] is not None


def test_no_job_found_stops(world, monkeypatch, evidence):
    jt = FixtureJobType(evidence, {})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    d = core.judge(RunIdentity("ghost", "r1", 1))
    assert (d.retry, d.reason) == (False, "no spark job found for ghost-r1-t1")


def test_an_unjudged_earlier_attempt_is_picked_up(world, monkeypatch, evidence):
    """Attempt 1's worker died before judging; attempt 2 stores its failure first."""
    jt = FixtureJobType(evidence, {1: "skew_agg", 2: None})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    jt.submit(RunIdentity("skew_agg", "r1", 1), {})
    lines = []
    core.overrides_for(RunIdentity("skew_agg", "r1", 2), log=lines.append)
    stored = world["ledger"].failures
    assert [(f["app_name"], f["error_code"], f["run"].attempt) for f in stored] == [
        ("skew_agg-r1-t1", "skew_partition", 1)]
    assert any("safety net" in line for line in lines)
    core.overrides_for(RunIdentity("skew_agg", "r1", 2), log=lines.append)
    assert len(world["ledger"].failures) == 1


# ---------------------------------------------------------------- flows without a setting

def test_transient_failure_is_rerun_as_is(world):
    _, submitted, d = world["play"]("orders_daily", "r1", {1: "commit_conflict", 2: None})
    assert submitted == [{}, {}] and d is None
    led = world["ledger"]
    assert led.overrides == []
    assert (led.failures[0]["action"], led.failures[0]["decision"]) == ("retry", "retry")
    # The second attempt still answers to the failure it re-ran.
    assert led.runs["orders_daily-r1-t2"]["parent"] == 1


def test_retry_decision(world):
    _, _, d = world["play"]("orders_daily", "r1", {1: "commit_conflict"})
    assert d == core.Decision(True, "retrying as-is", "commit_conflict", 1, None, "retry", None)


def test_retry_after_carries_the_rules_delay(world):
    _, _, d = world["play"]("orders_daily", "r1", {1: "path_not_found"})
    assert d == core.Decision(True, "retrying as-is after 600s", "source_missing", 1, None,
                              "retry_after", 600)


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
    _, submitted, d = world["play"]("job", "r1", {1: "skew_agg", 2: "commit_conflict", 3: None})
    assert submitted == [{}, {PARTITIONS: "200"}, {PARTITIONS: "200"}] and d is None
    assert world["ledger"].runs["job-r1-t3"]["parent"] == 2
    _, submitted, _ = world["play"]("job", "r2", {1: None})
    assert submitted == [{PARTITIONS: "200"}]              # verified by the run that succeeded
