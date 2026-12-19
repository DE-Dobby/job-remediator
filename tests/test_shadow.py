"""Shadow scoring: candidates, what is sent to Jev, what is stored, and that none of it
changes a decision. Jev is always a fake here; nothing touches the network.
"""
import io
import json
import socket
import urllib.error

import pytest

from remediator import candidates, config, core, jev, shadow
from remediator.core import RunIdentity
from tests.conftest import FakeJev, NAMED, JOBS

RETRY_RULE = {"rule_id": 18, "error_code": "commit_conflict", "action": "retry",
              "condition": None, "max_retries": None, "delay_s": None, "allowed_delays": [120]}
PARTITIONS = "conf.spark.sql.shuffle.partitions"
ORDERS = "lake.sales.orders"
ALTERNATIVE = "after waiting 120 seconds"


# ---------------------------------------------------------------- candidates

def kinds(cands):
    return [(c["position"], c["kind"], c["delay_s"]) for c in cands]


def test_the_rules_answer_is_first_then_one_allowed_delay():
    cands = candidates.generate({"action": "retry", "rule_id": 18}, RETRY_RULE, True)
    assert kinds(cands) == [(1, "retry", None), (2, "retry_after", 120)]
    assert [c["candidate_key"] for c in cands] == ["retry|||", "retry_after|||120"]
    assert all(c["rule_snapshot"] == RETRY_RULE and c["rule_id"] == 18 for c in cands)


def test_at_most_one_delay_alternative_and_no_duplicates():
    rule = {**RETRY_RULE, "allowed_delays": [120, 120, 300, 600]}
    assert kinds(candidates.generate({"action": "retry", "rule_id": 18}, rule, True)) == [
        (1, "retry", None), (2, "retry_after", 120)]
    # A retry_after rule that lists its own delay: the duplicate is dropped, the next kept.
    rule = {**RETRY_RULE, "action": "retry_after", "delay_s": 120, "allowed_delays": [120, 300]}
    sug = {"action": "retry_after", "rule_id": 18, "delay_s": 120}
    assert kinds(candidates.generate(sug, rule, True)) == [
        (1, "retry_after", 120), (2, "retry_after", 300)]


def test_values_that_are_not_delays_make_no_candidate():
    rule = {**RETRY_RULE, "allowed_delays": ["120", -5, 0, True, None, 1.5]}
    assert kinds(candidates.generate({"action": "retry", "rule_id": 18}, rule, True)) == [
        (1, "retry", None)]


def test_an_adjust_has_only_the_rules_answer():
    sug = {"action": "adjust", "rule_id": 4, "suggest_path": PARTITIONS, "suggest_from": "8",
           "suggest_to": "200"}
    [c] = candidates.generate(sug, {"rule_id": 4, "allowed_delays": [60]}, True)
    assert (c["kind"], c["target_path"], c["from_value"], c["to_value"], c["candidate_key"]) == (
        "adjust", PARTITIONS, "8", "200", f"adjust|{PARTITIONS}|200|")


@pytest.mark.parametrize("sug,rule,retryable", [
    ({"action": "escalate", "rule_id": 18}, RETRY_RULE, True),     # the rule escalates
    ({"action": "retry", "rule_id": 18}, RETRY_RULE, False),       # not retryable
    ({"action": "retry"}, None, True),                             # no rule behind it
])
def test_what_a_model_may_not_override_has_no_candidates(sug, rule, retryable):
    assert candidates.generate(sug, rule, retryable) == []


# ---------------------------------------------------------------- the shadow path

def declare(world, job, safe):
    world["ledger"].declare(RunIdentity(job, "r1", 1, scheduler="test"), ORDERS, safe)


def test_both_candidates_are_scored_and_stored_and_the_rule_still_decides(world):
    declare(world, "orders", "yes")
    fake = FakeJev(lambda state: 0.9 if ALTERNATIVE in state["candidate"]["action"] else 0.4)
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    led = world["ledger"]
    # The rule's: its own delay (240s plus the failure's share of the 60s jitter).
    assert d.action == "retry_after" and 240 <= d.delay_s <= 300
    assert d.reason == f"retrying as-is after {d.delay_s}s"
    assert [(c["position"], c["kind"], c["delay_s"], c["eligible"]) for c in led.candidates] == [
        (1, "retry_after", d.delay_s, True), (2, "retry_after", 120, True)]
    assert [(j["candidate_id"], j["judge"], j["judge_version"], j["prompt_version"],
             j["policy_id"], j["status"], j["score"], j["latency_ms"]) for j in led.judgments] == [
        (1, "jev", "jev-fake", "v2", 1, "ok", 0.4, 180),
        (2, "jev", "jev-fake", "v2", 1, "ok", 0.9, 180)]
    assert all(j["context"] == s and j["context_as_of"] is not None
               for j, s in zip(led.judgments, fake.states))            # exactly what was sent
    [dec] = led.decisions
    assert (dec["decided_by"], dec["mode"], dec["policy_id"], dec["candidate_id"],
            dec["suggestion_id"]) == ("rule", "shadow", 1, 1, None)   # no thresholds: no suggestion


def test_an_alternative_needs_declared_rerun_safety(world):
    """Undeclared outputs: the rule's own answer is scored, the alternative is stored as
    not eligible and never sent."""
    fake = FakeJev()
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    first, second = world["ledger"].candidates
    assert (first["eligible"], second["eligible"]) == (True, False)
    assert second["ineligible_reason"].startswith("re-run safety is 'unknown'")
    assert [s["candidate"]["action"] for s in fake.states] == [
        f"re-run with no change after waiting {d.delay_s} seconds"]


def test_an_unsafe_job_has_no_eligible_candidate_and_jev_is_not_asked(world):
    """The rule's own re-run is refused for a job declared rerun_safe=no (see
    test_rerun_safety.py), so nothing is left to score."""
    declare(world, "orders", "no")
    fake = FakeJev()
    world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    first, second = world["ledger"].candidates
    assert (first["eligible"], second["eligible"]) == (False, False)
    assert first["ineligible_reason"].startswith("re-run refused")
    assert "'no'" in second["ineligible_reason"]
    assert fake.states == []


def test_a_candidate_stopped_by_a_cap_is_stored_and_not_scored(world):
    declare(world, "orders", "yes")
    fake = FakeJev()
    _, _, d = world["play"]("orders", "r1", dict.fromkeys((1, 2, 3), "commit_conflict"), jev=fake)
    assert d.action == "escalate"
    last = [c for c in world["ledger"].candidates if c["failure_id"] == 3]
    assert [(c["eligible"], c["ineligible_reason"]) for c in last] == [
        (False, "reached the maximum of 3 attempts")] * 2
    assert len(fake.states) == 4                       # attempts 1 and 2 only, two each
    assert world["ledger"].decisions[-1]["candidate_id"] is None


@pytest.mark.parametrize("fixture", ["commit_state_unknown", "class_not_found", "ansi_error"])
def test_an_escalating_rule_has_no_candidates_and_jev_is_not_asked(world, fixture):
    fake = FakeJev()
    _, _, d = world["play"]("orders", "r1", {1: fixture}, jev=fake)
    assert d.action == "escalate"
    assert (world["ledger"].candidates, world["ledger"].judgments, fake.states) == ([], [], [])


def test_an_adjustment_is_scored_with_its_own_knob(world):
    fake = FakeJev()
    _, _, d = world["play"]("partitions_8", "r1", {1: "partitions_8"}, jev=fake)
    assert d.applied == {PARTITIONS: "200"}
    [state] = fake.states
    assert state["candidate"] == {
        "action": f"change {PARTITIONS} from 8 to 200 and re-run", "kind": "adjust",
        "changes_a_setting": True, "ladder": {"step": 1, "steps": 4, "steps_left_after": 3}}
    assert state["failure"]["error_type"] == "skew_partition"
    assert set(state["track_record"].values()) == {"never tried"}


def test_the_track_record_is_what_the_same_action_did_before(world):
    """Run 1: 200 partitions complete. Run 2 starts from the verified 200 and fails again, so
    its failure is asked about 400: a value never tried, on a setting with a record."""
    world["play"]("partitions_8", "r1", {1: "partitions_8", 2: None})
    fake = FakeJev()
    world["play"]("partitions_8", "r2", {1: "partitions_8", 2: None}, jev=fake)
    [state] = fake.states
    assert state["candidate"]["action"] == f"change {PARTITIONS} from 200 to 400 and re-run"
    assert state["track_record"] == {
        "this_exact_change_on_this_job": "never tried",
        "this_kind_of_change_on_this_job": "completed 1 of 1 times",
        "this_exact_change_on_other_jobs_with_this_error": "never tried",
        "this_kind_of_change_on_other_jobs_with_this_error": "never tried",
        "already_tried_in_this_run": "never tried"}
    # Another job with the same error: the first job's record is the other jobs' record.
    fake = FakeJev()
    world["play"]("partitions_8_2", "r1", {1: "partitions_8"}, jev=fake)
    record = fake.states[0]["track_record"]
    assert record["this_exact_change_on_this_job"] == "never tried"
    assert record["this_exact_change_on_other_jobs_with_this_error"] == "completed 1 of 1 times"
    assert record["this_kind_of_change_on_other_jobs_with_this_error"] == "completed 2 of 2 times"


def test_delay_bands_and_ladder_positions():
    assert [candidates.delay_band(d) for d in (None, 0, 30, 120, 241, 300, 600, 3600)] == [
        "none", "none", "under_60s", "60s_to_180s", "180s_to_360s", "180s_to_360s",
        "360s_to_900s", "over_900s"]
    rule = {"steps": ["512m", "640m", "1g"]}
    step = {"kind": "adjust", "to_value": "1g", "rule_snapshot": rule}
    assert candidates.ladder(step) == {"step": 3, "steps": 3, "steps_left_after": 0}
    assert candidates.ladder({**step, "to_value": "640m"})["steps_left_after"] == 1
    assert candidates.ladder({**step, "to_value": "2g"}) is None        # not one of the steps
    assert candidates.ladder({"kind": "retry", "rule_snapshot": rule}) is None


def test_evidence_ranges_are_names_not_numbers(evidence):
    """What stands behind a classification leaves as a range written in the code."""
    ev = evidence("skew_agg")
    poison(ev)
    got = core.jobtypes.get("spark").ranges(ev, {})
    assert set(got) == {"executors_failed", "failed_stage_tasks", "spill_to_task_heap",
                        "shuffle_partition_to_task_heap", "slowest_task_to_median",
                        "heap_peak_to_limit"}
    assert got["spill_to_task_heap"] in ("under_half", "half_to_2x", "over_2x")
    assert got["slowest_task_to_median"] == "over_5x"
    assert jev.unsafe_strings(got) == []
    assert not any(ch.isdigit() and v.replace("_", "").isdigit() for v in got.values() for ch in v)
    empty = core.jobtypes.get("spark").ranges({"config": {}}, {})
    assert set(empty.values()) == {"unknown", "none"}


@pytest.mark.parametrize("fixture", sorted(set(JOBS) | set(NAMED)))
@pytest.mark.parametrize("answer", [0.0, 1.0, jev.Answer(jev.TIMEOUT), RuntimeError("down")])
def test_the_decision_is_the_same_with_and_without_jev(world, monkeypatch, evidence, ruleset,
                                                       fixture, answer):
    """Whatever Jev says, or fails to say, every fixture is decided as the rule decides."""
    script = dict.fromkeys((1, 2, 3), fixture)
    declare(world, "job", "yes")
    _, with_jev, d1 = world["play"]("job", "with", script, jev=FakeJev(answer))
    _, without, d2 = world["play"]("job", "without", script, jev=None)
    strip = lambda d: (d.retry, d.reason, d.error_code, d.applied, d.action, d.delay_s)
    assert strip(d1) == strip(d2) and with_jev == without


# ---------------------------------------------------------------- Jev down, slow, malformed

@pytest.mark.parametrize("answer,status", [
    (RuntimeError("connection refused"), "error"),
    (jev.Answer(jev.ERROR, latency_ms=12), "error"),
    (jev.Answer(jev.TIMEOUT, latency_ms=3000), "timeout"),
    (jev.Answer(jev.MALFORMED, latency_ms=150), "malformed"),
])
def test_a_failed_jev_call_is_recorded_and_the_rule_stands(world, answer, status):
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=FakeJev(answer))
    assert (d.retry, d.action) == (True, "retry_after")
    [j] = world["ledger"].judgments
    assert (j["status"], j["score"]) == (status, None)
    assert world["ledger"].decisions[0]["suggestion_id"] is None


def test_a_broken_judgment_store_does_not_stop_the_decision(world, monkeypatch):
    def broken(*a, **k):
        raise RuntimeError("database went away")
    monkeypatch.setattr(world["ledger"], "store_judgment", broken)
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=FakeJev())
    assert d.action == "retry_after" and len(world["ledger"].decisions) == 1


def test_without_a_key_nothing_is_sent_and_candidates_are_still_stored(world):
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev="env")
    assert d.action == "retry_after"
    assert len(world["ledger"].candidates) == 2 and world["ledger"].judgments == []


def test_a_stored_answer_is_not_asked_for_again(world):
    fake = FakeJev()
    world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    led = world["ledger"]
    stored = led.store_candidates(led, 1, [])
    shadow.score(led, led, fake, stored, lambda c: pytest.fail("asked again"), led.policy, None)
    assert len(fake.states) == 1 and len(led.judgments) == 1


@pytest.mark.parametrize("body", [
    {}, {"answers": {}}, {"answers": {"run_success": {"type": "text", "noul": 0.5}}},
    {"answers": {"run_success": {"type": "noul"}}},
    {"answers": {"run_success": {"type": "noul", "noul": "high"}}},
    {"answers": {"run_success": {"type": "noul", "noul": 1.2}}},
    {"answers": {"run_success": {"type": "noul", "noul": -0.1}}},
    {"answers": {"run_success": {"type": "noul", "noul": float("nan")}}},
    {"answers": {"run_success": {"type": "noul", "noul": True}}},
    {"answers": {"run_success": None}}, None, [], "0.5",
])
def test_anything_but_a_probability_is_malformed(body):
    assert jev.parse(body) == jev.Answer(jev.MALFORMED)


def test_a_probability_is_read_with_its_usage():
    body = {"model": "jev-1.13.0", "answers": {"run_success": {"type": "noul", "noul": 0.25}},
            "usage": {"input_tokens": 310, "output_tokens": 1}}
    assert jev.parse(body) == jev.Answer(jev.OK, 0.25, None, 310, 1)
    assert jev.parse({"answers": {"run_success": {"type": "noul", "noul": 1}}}).score == 1.0


# ---------------------------------------------------------------- thresholds

def test_bands():
    policy = {"t_reject": 0.2, "t_accept": 0.8}
    assert [shadow.band(s, policy) for s in (0.8, 0.95, 0.2, 0.0, 0.5, None)] == [
        "accepted", "accepted", "rejected", "rejected", "ambiguous", "unresolved"]
    assert shadow.band(0.99, {"t_reject": None, "t_accept": None}) == "unset"
    assert shadow.band(0.99, None) == "unset"


def test_with_thresholds_the_first_accepted_is_stored_as_the_suggestion_only(world):
    """Shadow with thresholds set: Jev prefers the other delay, the rule still uses its own."""
    declare(world, "orders", "yes")
    world["ledger"].policy = {"policy_id": 7, "mode": "shadow", "t_reject": 0.2, "t_accept": 0.8}
    fake = FakeJev(lambda state: 0.9 if ALTERNATIVE in state["candidate"]["action"] else 0.4)
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    [dec] = world["ledger"].decisions
    assert d.action == "retry_after" and d.delay_s >= 240
    assert (dec["candidate_id"], dec["suggestion_id"], dec["policy_id"]) == (1, 2, 7)
    assert {j["policy_id"] for j in world["ledger"].judgments} == {7}
    # Both accepted: the first in generation order wins, not the highest score.
    world["play"]("orders", "r2", {1: "commit_conflict"},
                  jev=FakeJev(lambda state: 0.99 if ALTERNATIVE in state["candidate"]["action"] else 0.85))
    assert world["ledger"].decisions[-1]["suggestion_id"] == 3


# ---------------------------------------------------------------- what may leave

SECRETS = ["SECRETJOB", "SECRETRUN", "SECRETDAG", "SECRETTASK", "secret-table", "s3a://secret-bucket",
           "secret-host.internal", "hunter2", "SecretPipelineException", "secret message",
           "secret-pod", "SECRET_CONDITION/with path", "secret-user"]
STATE_KEYS = {"failure", "candidate", "track_record"}


def poison(ev, shape=False):
    """Put a marker in every place a job, its configuration or its logs can write.

    shape=True also replaces what the classifier reads (error conditions, failed
    stages), which would change the classification; used where only signals matter.
    """
    ev["job_name"] = "SECRETJOB"
    ev["error_message"] = "driver failed on secret-host.internal: secret message"
    cfg = ev["config"]
    cfg["conf"].update({"spark.sql.catalog.polaris.uri": "http://secret-host.internal:8181",
                        "spark.sql.catalog.polaris.credential": "secret-user:hunter2",
                        "spark.eventLog.dir": "s3a://secret-bucket/events"})
    cfg["env"].update({"DB_PASSWORD": "hunter2", "TARGET_TABLE": "secret-table"})
    for pod in [ev["driver"], *ev["executors"]]:
        pod["pod_name"] = "secret-pod-1"
        pod["pod_message"] = "secret message"
    log = ev["log"]
    log["exceptions"].append({"class": "com.acme.SecretPipelineException",
                              "message": "secret message about secret-table at s3a://secret-bucket"})
    log["exceptions"][0]["message"] += " secret message secret-table"
    if shape:
        log["error_classes"] = ["SECRET_CONDITION/with path", "lowercase.secret message"]
        ev["history"]["failed_stages"] = [{"stage_id": 1, "attempt_id": 0, "num_tasks": 1,
                                           "shuffle_read": 0, "spill": 0, "task_max_ms": 1,
                                           "task_median_ms": 1}]
    for stage in ev["history"]["failed_stages"]:
        stage["failure_reason"] = "secret message on secret-host.internal"
    log["error_class"] = "com.acme.SecretPipelineException"
    log["error_text"] = "secret message: could not commit secret-table"
    log["first_error"] = "com.acme.SecretPipelineException: secret message"
    log["excerpt"] = "WARN secret message secret-host.internal hunter2 secret-table"
    log["python_exc"] = {"class": "acme.SecretPipelineException", "message": "secret message"}
    ev["history"]["sql_ops"] = [*ev["history"]["sql_ops"], "Exchange", "Scan parquet secret-table",
                                "Execute InsertIntoHadoopFsRelationCommand s3a://secret-bucket"]


@pytest.mark.parametrize("fixture", ["commit_conflict", "partitions_8", "s3_slowdown", "udf_oom_killed"])
def test_no_raw_text_conf_value_or_identifier_is_sent_to_jev(world, fixture):
    led = world["ledger"]
    ident = dict(workflow_id="SECRETDAG", task_id="SECRETTASK")
    led.declare(RunIdentity("SECRETJOB", "SECRETRUN", 1, scheduler="test", **ident),
                "secret-table", "yes")
    led.declare(RunIdentity("other", "SECRETRUN", 1, scheduler="test"), "secret-table", "yes")
    world["play"]("other", "SECRETRUN", {1: "commit_conflict"}, mutate=poison,
                  failed_at="2026-11-20T03:00:00Z")
    fake = FakeJev()
    _, _, d = world["play"]("SECRETJOB", "SECRETRUN", {1: fixture, 2: fixture}, jev=fake,
                            mutate=poison, failed_at="2026-11-20T03:01:00Z", **ident)
    assert fake.states, "something was scored"
    for state in fake.states:
        sent = json.dumps(jev.request_body(state, "jev-fake"))
        for secret in SECRETS:
            assert secret.lower() not in sent.lower(), (secret, sent)
        assert set(state) == STATE_KEYS
        assert set(state["candidate"]) == {"action", "kind", "changes_a_setting", "ladder"}
        assert set(state["failure"]) == {"error_type", "failure_mode", "attempt",
                                         "attempts_allowed", "signals", "evidence",
                                         "other_jobs_failing_on_same_table"}
        assert jev.unsafe_strings(state) == []
        # Signals are keys from the fixed vocabulary, nothing else.
        assert all(isinstance(k, str) and "secret" not in k.lower()
                   for k in state["failure"]["signals"])
    # The same holds for what is kept: the stored context is what was sent.
    assert [j["context"] for j in led.judgments] == fake.states
    if fixture == "commit_conflict":
        assert fake.states[0]["failure"]["other_jobs_failing_on_same_table"] == 1


def test_signals_never_carry_text_a_job_wrote(evidence):
    ev = evidence("commit_conflict")
    poison(ev, shape=True)
    rows = core.jobtypes.get("spark").signals(ev, {})
    keys = [r[0] for r in rows]
    assert "exception=CommitFailedException" in keys and "exit_code=1" in keys
    assert "plan_op=Exchange" in keys and "stage.single_task" in keys
    assert not [r for r in rows if any(s.lower() in json.dumps(r).lower() for s in SECRETS)]
    assert keys == sorted(set(keys))


def test_the_context_is_built_only_from_the_listed_facts():
    """build_context has no way in for text: it takes categories, counts and the candidate."""
    run = RunIdentity("SECRETJOB", "SECRETRUN", 2, scheduler="airflow:secret", workflow_id="SECRETDAG")
    cls = {"error_code": "commit_conflict", "failure_mode": "commit_failed",
           "error_text": "secret message", "error_class": "SecretPipelineException",
           "evidence": ["secret message"]}
    ctx = shadow.build_context(
        run=run, cls=cls, signal_keys=["exit_code=1"], max_tries=3, group=None,
        evidence={"spill_to_task_heap": "over_2x", "heap_peak_to_limit": "unknown",
                  "executors_failed": "none"},
        precedent={"job_value": {"succeeded": 3, "failed_same": 1, "failed_other": 0},
                   "job_action": {"succeeded": 0, "failed_same": 1, "failed_other": 1},
                   "others_error_value": {"succeeded": 0, "failed_same": 0, "failed_other": 0}},
        ladder=None,
        candidate={"kind": "retry_after", "delay_s": 120, "rule_snapshot": {"x": "secret message"},
                   "ineligible_reason": "secret message", "candidate_key": "retry_after|||120"})
    assert ctx == {
        "failure": {"error_type": "commit_conflict", "failure_mode": "commit_failed",
                    "attempt": 2, "attempts_allowed": 3, "signals": ["exit_code=1"],
                    "evidence": {"spill_to_task_heap": "over_2x"},     # only what says something
                    "other_jobs_failing_on_same_table": "not applicable"},
        "candidate": {"action": "re-run with no change after waiting 120 seconds",
                      "kind": "retry_after", "changes_a_setting": False,
                      "ladder": "not applicable"},
        "track_record": {
            "this_exact_change_on_this_job": "completed 3 of 4 times",
            "this_kind_of_change_on_this_job": "failed again 2 of 2 times",
            "this_exact_change_on_other_jobs_with_this_error": "never tried",
            # A record that could not be read is unknown, not "never tried".
            "this_kind_of_change_on_other_jobs_with_this_error": "unknown",
            "already_tried_in_this_run": "unknown"}}
    assert jev.unsafe_strings(ctx) == []


def test_a_state_that_holds_free_text_is_not_sent(world):
    """The second check: if a value that looks like text ever reaches the state, the call
    is not made and the failure to send is what gets recorded."""
    led = world["ledger"]
    fake = FakeJev()
    cand = {"candidate_id": 1, "position": 1, "kind": "adjust", "eligible": True}
    leaky = {"candidate": {"kind": "adjust", "to": "s3a://secret-bucket/path"},
             "note": "could not commit table secret-table: \"x\""}
    assert shadow.score(led, led, fake, [cand], lambda c: leaky, led.policy, None,
                        log=lambda m: None) is None
    assert fake.states == []
    [j] = led.judgments
    assert (j["status"], j["score"]) == ("error", None)
    assert j["context"] == {"not_sent": ["state.candidate.to", "state.note"]}


@pytest.mark.parametrize("value,ok", [
    ("commit_conflict", True), ("exception=CommitFailedException", True), ("640m", True),
    (PARTITIONS, True), ("job A", True), ("-1", True), ("", True),
    ("s3a://bucket/x", False), ("/var/log/x", False), ("a\nb", False), ("it's", False),
    ("x" * 121, False), ("{\"a\": 1}", False), ("user@host", False),
])
def test_what_a_string_in_the_state_may_look_like(value, ok):
    assert (jev.unsafe_strings({"k": [value]}) == []) is ok
    assert jev.unsafe_strings({"k": {"n": 1, "f": 0.5, "b": True, "none": None}}) == []


# ---------------------------------------------------------------- the client

class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_the_request_is_the_typesafe_noul_question(monkeypatch):
    seen = {}

    def urlopen(req, timeout):
        seen.update(url=req.full_url, timeout=timeout, auth=req.get_header("Authorization"),
                    method=req.get_method(), body=json.loads(req.data))
        return Response(json.dumps({"answers": {"run_success": {"type": "noul", "noul": 0.62}},
                                    "usage": {"input_tokens": 200, "output_tokens": 1}}).encode())
    monkeypatch.setattr(jev.urllib.request, "urlopen", urlopen)
    client = jev.JevClient("k-test", model="jev-9", endpoint="https://jev.test/v1/systemone",
                           timeout_s=1.5)
    a = client.score({"candidate": {"kind": "retry"}})
    assert (a.status, a.score, a.input_tokens, a.output_tokens) == ("ok", 0.62, 200, 1)
    assert a.latency_ms is not None
    assert (seen["url"], seen["timeout"], seen["auth"], seen["method"]) == (
        "https://jev.test/v1/systemone", 1.5, "Bearer k-test", "POST")
    assert seen["body"] == {
        "state": {"candidate": {"kind": "retry"}}, "model": "jev-9",
        "questions": {"run_success": {"type": "noul", "instructions": jev.QUESTION,
                                      "criteria": jev.CRITERIA}}}


@pytest.mark.parametrize("failure,status", [
    (socket.timeout("timed out"), "timeout"),
    (urllib.error.URLError(socket.timeout("timed out")), "timeout"),
    (urllib.error.URLError("connection refused"), "error"),
    (urllib.error.HTTPError("https://jev.test", 503, "unavailable", {}, None), "error"),
    (urllib.error.HTTPError("https://jev.test", 401, "unauthorized", {}, None), "error"),
    (OSError("network unreachable"), "error"),
    (b"<html>bad gateway</html>", "malformed"),
    (b'{"answers": {"run_success": {"type": "noul", "noul": 7}}}', "malformed"),
])
def test_the_client_reports_a_status_and_never_raises(monkeypatch, failure, status):
    def urlopen(req, timeout):
        if isinstance(failure, bytes):
            return Response(failure)
        raise failure
    monkeypatch.setattr(jev.urllib.request, "urlopen", urlopen)
    a = jev.JevClient("k-test", endpoint="https://jev.test").score({})
    assert (a.status, a.score) == (status, None) and a.latency_ms is not None


def test_the_key_comes_from_the_environment_only(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("JEV_API_KEY=from-dotenv\nREMEDIATOR_NAMESPACE=x\n")
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", str(env_file))
    assert config.get("REMEDIATOR_NAMESPACE") == "x"           # .env is read for settings
    assert config.jev_api_key() is None and jev.from_env() is None   # but never for the key
    monkeypatch.setenv("JEV_API_KEY", "from-env")
    client = jev.from_env()
    assert client is not None and client.model == config.JEV_MODEL
    assert "from-env" not in repr(vars(client).get("model", "")) + client.endpoint


# ---------------------------------------------------------------- a second judge: a local model

class FakeLlm(FakeJev):
    model = "llama-fake"

    def prompt_version(self, graph):
        return "v1-logprob-graph" if graph else "v1-logprob"
    time_budget_s = 5


def test_a_local_model_is_stored_next_to_jev_and_decides_nothing(world):
    declare(world, "orders", "yes")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"},
                            jev=FakeJev(0.4), llm=FakeLlm(0.8))
    led = world["ledger"]
    assert d.action == "retry_after"
    rows = sorted((j["candidate_id"], j["judge"], j["judge_version"], j["prompt_version"],
                   j["status"], j["score"]) for j in led.judgments)
    assert rows == [(1, "jev", "jev-fake", "v2", "ok", 0.4), (1, "llm", "llama-fake", "v1-logprob", "ok", 0.8),
                    (2, "jev", "jev-fake", "v2", "ok", 0.4), (2, "llm", "llama-fake", "v1-logprob", "ok", 0.8)]
    assert led.decisions[0]["suggestion_id"] is None


def test_the_local_model_alone_scores_and_gets_the_same_state(world):
    declare(world, "orders", "yes")
    jev_fake, llm = FakeJev(0.4), FakeLlm(0.8)
    world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_fake, llm=llm)
    assert llm.states == jev_fake.states
    only = FakeLlm(0.1)
    world["play"]("orders", "r2", {1: "commit_conflict"}, jev=None, llm=only)
    assert only.states and {j["judge"] for j in world["ledger"].judgments[-2:]} == {"llm"}


@pytest.mark.parametrize("answer,status", [
    (RuntimeError("down"), "error"), (jev.Answer(jev.TIMEOUT, latency_ms=20000), "timeout"),
    (jev.Answer(jev.MALFORMED), "malformed")])
def test_a_failed_local_model_leaves_the_rules_answer(world, answer, status):
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=None, llm=FakeLlm(answer))
    assert (d.retry, d.action) == (True, "retry_after")
    assert {(j["judge"], j["status"], j["score"]) for j in world["ledger"].judgments} == {
        ("llm", status, None)}
