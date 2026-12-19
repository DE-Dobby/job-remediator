"""A kept override is re-tested: one step back toward the job's original value after
enough runs completed with it, or once it has expired. Played through the core on the
in-memory ledger; the SQL is covered by test_flow_db.py."""
import dataclasses
import datetime

import pytest

from remediator import config, core

PARTITIONS = "conf.spark.sql.shuffle.partitions"
MEMORY = "driver.memory"


@pytest.fixture
def play(world):
    return world["play"]


def completes(play, job, n, start=0):
    """Play n runs that complete on their first attempt; return what each was submitted with."""
    return [play(job, f"ok{start + i}", {1: None})[1][0] for i in range(n)]


def expire(world, job, path):
    world["ledger"].kept(job, path)["expires_at"] = core._now() - datetime.timedelta(seconds=1)


def stepdowns(world):
    return [(s["target_path"], s["from_value"], s["to_value"], s["cause"], s["outcome"])
            for s in world["ledger"].stepdowns]


def test_after_enough_completed_runs_the_next_one_tries_a_step_back(world, play):
    """partitions_8: 8 partitions failed, 200 held. Five runs later 8 is tried again; it
    completes, so nothing is left to override."""
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    kept = world["ledger"].kept("partitions_8", PARTITIONS)
    assert (kept["value"], kept["original_value"], kept["successes"]) == ("200", "8", 0)
    assert kept["expires_at"] - core._now() > datetime.timedelta(days=29)
    assert completes(play, "partitions_8", 5) == [{PARTITIONS: "200"}] * 5
    assert kept["successes"] == 5 and stepdowns(world) == []
    assert completes(play, "partitions_8", 1, 5) == [{}]          # the job's own 8 again
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "successes", "succeeded")]
    assert world["ledger"].kept("partitions_8", PARTITIONS) is None
    assert completes(play, "partitions_8", 1, 6) == [{}]
    assert any("override is removed" in line for line in world["log"])


def test_a_step_back_goes_one_step_and_the_lower_value_is_kept(world, play):
    """driver_broadcast ended at 4g after two steps from 1g: back to 2g first."""
    _, submitted, _ = play("broadcast", "monday",
                           {1: "driver_broadcast", 2: "driver_broadcast", 3: None})
    assert submitted == [{}, {MEMORY: "2g"}, {MEMORY: "4g"}]
    assert world["ledger"].kept("broadcast", MEMORY)["original_value"] == "1g"
    completes(play, "broadcast", 5)
    assert completes(play, "broadcast", 1, 5) == [{MEMORY: "2g"}]
    kept = world["ledger"].kept("broadcast", MEMORY)
    assert (kept["value"], kept["successes"], kept["held"]) == ("2g", 0, False)
    # It is counted afresh; then the next step back is the original.
    assert completes(play, "broadcast", 5, 6) == [{MEMORY: "2g"}] * 5
    assert completes(play, "broadcast", 1, 11) == [{}]
    assert stepdowns(world) == [(MEMORY, "4g", "2g", "successes", "succeeded"),
                                (MEMORY, "2g", "1g", "successes", "succeeded")]
    assert world["ledger"].kept("broadcast", MEMORY) is None


def test_a_step_back_that_fails_the_same_way_goes_back_up_and_is_held(world, play):
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    completes(play, "partitions_8", 5)
    _, submitted, d = play("partitions_8", "probe", {1: "partitions_8", 2: None})
    assert submitted == [{}, {PARTITIONS: "200"}] and d is None
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "successes", "failed_same")]
    led = world["ledger"]
    decision = led.decisions[-1]
    assert decision["action"] == "adjust" and decision["reason"] == (
        f"step-down of {PARTITIONS} to 8 failed (skew_partition): retrying with the kept 200")
    assert led.outcomes[decision["decision_id"]] == "succeeded"
    kept = led.kept("partitions_8", PARTITIONS)
    assert (kept["value"], kept["held"], kept["successes"]) == ("200", True, 1)
    assert len([o for o in led.overrides if o["target_path"] == PARTITIONS]) == 1   # no new row
    # Held: however many runs complete, it is not tried again...
    assert completes(play, "partitions_8", 8, 5) == [{PARTITIONS: "200"}] * 8
    # ...until it expires. Then once more, and it is held again with a new expiry.
    expire(world, "partitions_8", PARTITIONS)
    _, submitted, _ = play("partitions_8", "expired", {1: "partitions_8", 2: None})
    assert submitted == [{}, {PARTITIONS: "200"}]
    assert stepdowns(world)[-1] == (PARTITIONS, "200", "8", "expired", "failed_same")
    assert kept["held"] and kept["expires_at"] > core._now()


def test_a_step_back_that_fails_another_way_also_goes_back_to_the_kept_value(world, play):
    """ansi_error is escalated by its rule. On a step-down attempt it is re-run first:
    the attempt did not run with the settings known to work."""
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    completes(play, "partitions_8", 5)
    _, submitted, d = play("partitions_8", "probe", {1: "ansi_error", 2: "ansi_error"})
    assert submitted == [{}, {PARTITIONS: "200"}]
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "successes", "failed_other")]
    assert (d.action, d.error_code) == ("escalate", "non_resource")    # the second attempt
    first = world["ledger"].decisions[-2]
    assert first["action"] == "adjust" and "(non_resource)" in first["reason"]
    kept = world["ledger"].kept("partitions_8", PARTITIONS)
    assert (kept["value"], kept["held"], kept["successes"]) == ("200", True, 0)


def test_an_expired_override_is_stepped_back_before_enough_runs(world, play):
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    assert completes(play, "partitions_8", 1) == [{PARTITIONS: "200"}]
    expire(world, "partitions_8", PARTITIONS)
    assert completes(play, "partitions_8", 1, 1) == [{}]
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "expired", "succeeded")]


def test_a_failed_run_starts_the_count_again(world, play):
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    completes(play, "partitions_8", 4)
    kept = world["ledger"].kept("partitions_8", PARTITIONS)
    assert kept["successes"] == 4
    play("partitions_8", "flaky", {1: "catalog_unavailable", 2: None})   # re-run as-is, completes
    assert kept["successes"] == 1
    assert completes(play, "partitions_8", 3, 4) == [{PARTITIONS: "200"}] * 3
    assert stepdowns(world) == [] and kept["successes"] == 4


def test_a_job_that_may_not_be_rerun_is_never_stepped_back(world, play, monkeypatch):
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    run = core.RunIdentity("partitions_8", "monday", 1, scheduler="test")
    world["ledger"].declare(run, "lake.t", rerun_safe="no")
    assert completes(play, "partitions_8", 7) == [{PARTITIONS: "200"}] * 7
    expire(world, "partitions_8", PARTITIONS)
    assert completes(play, "partitions_8", 1, 7) == [{PARTITIONS: "200"}]   # expired, still applied
    assert stepdowns(world) == []
    # Undeclared outputs count as unsafe when the owner said so.
    world["ledger"].outputs.clear()
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    assert completes(play, "partitions_8", 1, 8) == [{PARTITIONS: "200"}]
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    assert completes(play, "partitions_8", 1, 9) == [{}]


def test_both_triggers_can_be_turned_off(world, play, monkeypatch):
    monkeypatch.setattr(config, "STEPDOWN_AFTER_RUNS", 0)
    monkeypatch.setattr(config, "OVERRIDE_TTL_DAYS", 0)
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    kept = world["ledger"].kept("partitions_8", PARTITIONS)
    assert kept["expires_at"] is None
    assert completes(play, "partitions_8", 8) == [{PARTITIONS: "200"}] * 8
    assert stepdowns(world) == [] and kept["successes"] == 8


def test_an_override_without_a_known_original_is_left_alone(world, play):
    """Rows kept before migration 10 do not say where the job started."""
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    kept = world["ledger"].kept("partitions_8", PARTITIONS)
    kept["original_value"] = None
    expire(world, "partitions_8", PARTITIONS)
    assert completes(play, "partitions_8", 7) == [{PARTITIONS: "200"}] * 7
    assert stepdowns(world) == []


def test_only_the_first_attempt_tries_and_asking_twice_gives_the_same_answer(world, play):
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    completes(play, "partitions_8", 5)
    run = core.RunIdentity("partitions_8", "probe", 1, scheduler="test")
    log = world["log"].append
    assert core.overrides_for(run, log=log) == {}
    assert core.overrides_for(run, log=log) == {}                    # the same step-down
    assert len(world["ledger"].stepdowns) == 1
    # The attempt ended without ever being judged: the next one runs with the kept value.
    assert core.overrides_for(dataclasses.replace(run, attempt=2), log=log) == {PARTITIONS: "200"}
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "successes", "unobserved")]
    assert world["ledger"].kept("partitions_8", PARTITIONS)["held"]
    # A run that starts at a later attempt number does not start a step-down.
    world["ledger"].kept("partitions_8", PARTITIONS).update(held=False, successes=9)
    late = core.RunIdentity("partitions_8", "late", 2, scheduler="test")
    assert core.overrides_for(late, log=log) == {PARTITIONS: "200"}


def test_a_step_down_that_hits_a_stop_condition_is_closed_and_the_value_kept(world, play):
    """The node check refuses the kept value on the way back: escalated, but the
    step-down is closed and the override is still there."""
    play("partitions_8", "monday", {1: "partitions_8", 2: None})
    completes(play, "partitions_8", 5)
    _, submitted, d = play("partitions_8", "probe", {1: "partitions_8"},
                           blocked=lambda path, value: "does not fit")
    assert submitted == [{}] and d.action == "escalate"
    assert d.reason == (f"does not fit (the attempt was a step-down of {PARTITIONS} to 8; "
                        f"200 stays kept)")
    assert stepdowns(world) == [(PARTITIONS, "200", "8", "successes", "failed_same")]
    assert completes(play, "partitions_8", 1, 5) == [{PARTITIONS: "200"}]


def test_one_setting_per_run_the_expired_one_first(world, play):
    play("both", "monday", {1: "partitions_8", 2: "driver_broadcast", 3: None})
    led = world["ledger"]
    assert led.kept("both", PARTITIONS)["value"] == "200"
    assert led.kept("both", MEMORY)["value"] == "2g"
    completes(play, "both", 5)
    expire(world, "both", MEMORY)
    assert completes(play, "both", 1, 5) == [{PARTITIONS: "200"}]       # memory back at 1g
    assert completes(play, "both", 1, 6) == [{}]                        # then the partitions
    assert [s[:3] for s in stepdowns(world)] == [(MEMORY, "2g", "1g"), (PARTITIONS, "200", "8")]
