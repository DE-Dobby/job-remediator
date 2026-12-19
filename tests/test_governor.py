"""The kill switch and the global budgets on the in-memory ledger: what stops a re-run, what
it says, who is told. The SQL behind it runs on a real Postgres in test_governor_db.py."""
import pytest

from remediator import cli, config, core, governor, notify

PARTITIONS = "conf.spark.sql.shuffle.partitions"


@pytest.fixture
def told(monkeypatch):
    """Every event the judgment tried to send."""
    events = []
    monkeypatch.setattr(core.notify, "notify", lambda ev, conn=None, log=print, only=None:
                        events.append(ev) or [])
    return events


def test_nothing_is_paused_by_default_and_the_rule_stands(world):
    _, submitted, _ = world["play"]("partitions_8", "r1", {1: "partitions_8", 2: None})
    assert submitted == [{}, {PARTITIONS: "200"}]


def test_a_global_pause_turns_a_re_run_into_an_escalation_and_tells_a_person(world, told):
    world["ledger"].add_pause(None, "global", "", "incident 42", "kim")
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert submitted == [{}] and (d.retry, d.action) == (False, "escalate")
    assert d.reason.startswith("paused (global): incident 42") and "remediator resume" in d.reason
    assert world["ledger"].overrides == []          # nothing was written for the next try
    assert [e.kind for e in told] == ["escalate"] and "incident 42" in told[0].why


def test_a_pause_is_read_on_every_decision_with_no_restart(world):
    led = world["ledger"]
    _, s1, d1 = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert d1 is None and len(s1) == 2
    led.add_pause(None, "global", "", "", "kim")
    _, s2, d2 = world["play"]("skew_agg", "r2", {1: "skew_agg", 2: None})
    assert len(s2) == 1 and d2.action == "escalate"
    led.pauses.clear()                               # `remediator resume`
    _, s3, d3 = world["play"]("skew_agg", "r3", {1: "skew_agg", 2: None})
    assert d3 is None and len(s3) == 2


@pytest.mark.parametrize("scope,target,pauses", [
    ("dag", "sales", True), ("dag", "other", False),
    ("error_type", "skew_partition", True), ("error_type", "heap", False)])
def test_a_pause_covers_only_its_own_dag_or_error_type(world, scope, target, pauses):
    world["ledger"].add_pause(None, scope, target, "", "kim")
    _, submitted, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None}, workflow_id="sales")
    assert (len(submitted) == 1) is pauses


def test_a_failure_that_was_never_a_re_run_is_not_touched_by_a_pause(world, told):
    world["ledger"].add_pause(None, "global", "", "", "kim")
    _, _, d = world["play"]("ansi_error", "r1", {1: "ansi_error"})
    assert d.reason.startswith("non_resource is not re-run")     # its own reason, not the pause


def test_the_hourly_re_run_budget_stops_the_next_one_and_tells_once(world, told, monkeypatch):
    monkeypatch.setattr(config, "BUDGET_RERUNS_PER_HOUR", 2)
    for i in (1, 2):
        _, s, d = world["play"]("skew_agg", f"r{i}", {1: "skew_agg", 2: None})
        assert d is None
    _, s, d = world["play"]("next_job", "r3", {1: "skew_agg", 2: None})
    _, s4, d4 = world["play"]("next_job", "r4", {1: "skew_agg", 2: None})
    assert len(s) == len(s4) == 1 and d.action == d4.action == "escalate"
    assert "re-run budget used up: 2 automatic re-runs in the last hour (limit 2)" in d.reason
    budget = [e for e in told if e.kind == "budget"]
    assert len(budget) == 2 and len({e.key for e in budget}) == 1   # one key: sent once
    assert budget[0].key.startswith("budget:global_reruns_hour:")


def test_the_per_dag_budget_leaves_other_dags_alone(world, monkeypatch):
    monkeypatch.setattr(config, "BUDGET_DAG_RERUNS_PER_HOUR", 1)
    world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None}, workflow_id="a")
    _, s, d = world["play"]("skew_agg", "r2", {1: "skew_agg", 2: None}, workflow_id="a")
    assert d.action == "escalate" and "DAG a" in d.reason and len(s) == 1
    _, s, d = world["play"]("skew_agg", "r3", {1: "skew_agg", 2: None}, workflow_id="b")
    assert d is None and len(s) == 2


def test_the_memory_budget_counts_what_adjusts_raised(world, told, monkeypatch):
    # udf_pyspark_memory raises a memory setting; the cap is below one step
    monkeypatch.setattr(config, "BUDGET_MEMORY_MB_PER_HOUR", 1)
    _, submitted, d = world["play"]("udf_pyspark_memory", "r1", {1: "udf_pyspark_memory", 2: None})
    assert d.action == "escalate" and "memory budget used up" in d.reason and len(submitted) == 1
    assert [e.kind for e in told] == ["budget"]


def test_many_distinct_jobs_failing_trip_an_automatic_pause(world, told, monkeypatch):
    monkeypatch.setattr(config, "TRIP_JOBS", 3)
    for i in range(2):
        _, _, d = world["play"](f"job{i}", "r1", {1: "skew_agg", 2: None})
        assert d is None
    _, s, d = world["play"]("job2", "r1", {1: "skew_agg", 2: None})
    assert d.action == "escalate" and "3 distinct jobs failed" in d.reason
    _, s, d = world["play"]("job3", "r1", {1: "skew_agg", 2: None})      # still paused
    assert d.action == "escalate" and "automatic trip" in d.reason
    trips = [e for e in told if e.kind == "trip"]
    assert len(trips) == 2 and len({e.key for e in trips}) == 1
    assert world["ledger"].pauses[0]["source"] == "auto"


@pytest.mark.parametrize("old,new,mb", [("1g", "2g", 1024), ("512m", "1536m", 1024),
                                         ("1024", "3072", 2048), ("2g", "1g", 0)])
def test_memory_increase_reads_sizes_as_spark_does(old, new, mb):
    assert governor._mem_increase_mb("executor.memory", old, new) == mb
    assert governor._mem_increase_mb("conf.spark.sql.shuffle.partitions", "200", "400") == 0


@pytest.mark.parametrize("text,seconds", [("90s", 90), ("30m", 1800), ("12h", 43200), ("2d", 172800),
                                          (None, None)])
def test_durations(text, seconds):
    assert governor.parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["", "x", "10", "-5m", "0h", "abm"])
def test_a_bad_duration_is_refused(text):
    if text == "":
        assert governor.parse_duration(text) is None
        return
    with pytest.raises(ValueError):
        governor.parse_duration(text)


def test_pause_one_scope_at_a_time():
    with pytest.raises(ValueError, match="one scope"):
        governor.pause_command(None, "d", "e", "", None, None)
    with pytest.raises(ValueError, match="one scope"):
        governor.resume_command(None, "d", None, True, None)
