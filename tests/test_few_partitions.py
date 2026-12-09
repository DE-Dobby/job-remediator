"""Too few shuffle partitions for the data: skew_partition / partitions_too_few.

The job is faults/jobs/few_partitions.py: 200 even keys, about 1.1GB of shuffle, two
partitions, a 640m heap. The fixture is the collector's output for its first attempt on
the cluster (k3d, 2026-12-09), log excerpt emptied. Raising the partition count is what
fixes it there; a single hot key (skew_agg) is not this and stays with the heap.
"""
import pathlib

import pytest
import yaml

from remediator import rules
from remediator.jobtypes.spark import JOB_TYPE, classifier, collector
from remediator.jobtypes.spark.classifier import classify

MB = 2**20
ROOT = pathlib.Path(__file__).resolve().parent.parent
PARTITIONS = "conf.spark.sql.shuffle.partitions"
FIXTURE = "few_partitions"


def _code(ev):
    cls = classify(ev)
    return cls["error_code"], cls["failure_mode"]


def _stage(ev, **changes):
    ev["history"]["failed_stages"][0].update(changes)
    return ev


# ---------------------------------------------------------------- what the collector measures

def _st(status, written=0, read=0):
    return {"status": status, "shuffleWriteBytes": written, "shuffleReadBytes": read}


def test_shuffle_input_is_what_was_written_and_not_read_by_a_completed_stage():
    # As it ran: the scan stage wrote 1.1GB; the stage that reads it failed, and the
    # task that died reported nothing of its own.
    as_run = [_st("COMPLETE", written=1167951346), _st("SKIPPED"), _st("FAILED")]
    assert collector.unread_shuffle_bytes(as_run) == 1167951346
    # An earlier shuffle that a completed stage consumed is not waiting for anyone.
    chain = [_st("COMPLETE", written=400 * MB), _st("COMPLETE", written=90 * MB, read=400 * MB),
             _st("FAILED", read=10 * MB)]
    assert collector.unread_shuffle_bytes(chain) == 90 * MB
    # Both sides of a join wait for the stage that joins them.
    join = [_st("COMPLETE", written=300 * MB), _st("COMPLETE", written=200 * MB), _st("FAILED")]
    assert collector.unread_shuffle_bytes(join) == 500 * MB
    # A scan-side failure: nothing was written yet.
    assert collector.unread_shuffle_bytes([_st("FAILED"), _st("PENDING")]) == 0
    assert collector.unread_shuffle_bytes([]) == 0


def test_history_signals_carry_the_shuffle_input(monkeypatch):
    asked = []

    def history(path):
        asked.append(path)
        if path.endswith("stages?status=FAILED"):
            return [{"stageId": 2, "attemptId": 0, "numTasks": 2, "shuffleReadBytes": 0,
                     "status": "FAILED"}]
        if path.endswith("/stages"):
            return [_st("COMPLETE", written=1167951346), _st("SKIPPED"),
                    {"stageId": 2, **_st("FAILED")}]
        if "stages/2/0" in path:
            return {"tasks": {}}
        return []
    monkeypatch.setattr(collector, "history", history)
    [stage] = collector.history_signals("app-1")["failed_stages"]
    assert (stage["num_tasks"], stage["shuffle_read"], stage["shuffle_input"]) == (
        2, 0, 1167951346)
    # No failed stage: the full stage list is not even asked for.
    asked.clear()
    monkeypatch.setattr(collector, "history", lambda path: asked.append(path) or [])
    assert collector.history_signals("app-2")["failed_stages"] == []
    assert not any(p.endswith("/stages") for p in asked)


# ---------------------------------------------------------------- how it is classified

def test_the_cluster_capture_is_partitions_too_few(evidence):
    ev = evidence(FIXTURE)
    [stage] = ev["history"]["failed_stages"]
    # What makes it hard: the dying tasks left no read, no spill and no spread.
    assert (stage["shuffle_read"], stage["spill"], stage["read_tasks"]) == (0, 0, 0)
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("skew_partition", "partitions_too_few")
    assert cls["evidence"][1:] == [
        "executor exit 52 (JVM OutOfMemoryError)",
        "failed stage 2.0 has 2 partition(s) for 1114MB of shuffle input: 557MB each, "
        "87% of the 640MB heap a task has · spill 0MB",
        "shuffle.partitions=2 · executor memory=640m"]


def test_the_rule_raises_the_partition_count_not_the_memory(evidence, ruleset):
    ev = evidence(FIXTURE)
    sug = rules.choose("skew_partition", *ruleset("skew_partition"), ev["config"],
                       "partitions_too_few", classifier.current_value)
    assert (sug["action"], sug["suggest_path"], sug["suggest_from"], sug["suggest_to"]) == (
        "adjust", PARTITIONS, "2", "200")


@pytest.mark.parametrize("task_max_ms,task_median_ms", [(1048, 7), (1189, 6), (900, 850)])
def test_task_times_do_not_matter(evidence, task_max_ms, task_median_ms):
    ev = _stage(evidence(FIXTURE), task_max_ms=task_max_ms, task_median_ms=task_median_ms)
    assert _code(ev) == ("skew_partition", "partitions_too_few")


def test_the_threshold_is_a_quarter_of_the_heap_one_task_has(evidence):
    quarter = 160 * MB                                         # of 640m on one core
    assert _code(_stage(evidence(FIXTURE), shuffle_input=2 * quarter)) == (
        "skew_partition", "partitions_too_few")
    assert _code(_stage(evidence(FIXTURE), shuffle_input=2 * quarter - 2))[0] == "heap"
    # Two cores share the heap: half the bytes per partition are already too many.
    ev = _stage(evidence(FIXTURE), shuffle_input=quarter)
    assert _code(ev)[0] == "heap"
    ev["config"]["executor_cores"] = 2
    assert _code(ev) == ("skew_partition", "partitions_too_few")
    # More memory for the same partitions: no longer too big.
    ev = _stage(evidence(FIXTURE), shuffle_input=2 * quarter)
    ev["config"]["executor_memory"] = "2g"
    assert _code(ev)[0] == "heap"


def test_once_the_partitions_are_small_a_failure_is_the_heaps(evidence):
    """After the adjustment adaptive execution left 21 partitions of about 56MB. Had it
    failed again, more partitions would not have been the answer a second time."""
    ev = _stage(evidence(FIXTURE), num_tasks=21)
    ev["config"]["conf"]["spark.sql.shuffle.partitions"] = "200"
    assert _code(ev) == ("heap", "generic_heap")


def test_a_scan_side_failure_has_no_shuffle_input(evidence):
    assert _code(_stage(evidence(FIXTURE), shuffle_input=0, num_tasks=48))[0] == "heap"


def test_wide_rows_are_not_fixed_by_partitions_even_when_the_input_is_large(evidence):
    """One partition holding a few huge rows (a collected hot key) among normal ones."""
    ev = _stage(evidence(FIXTURE), read_tasks=2, read_max_bytes=900 * MB, read_max_records=40,
                read_rest_bytes=200 * MB, read_rest_records=200_000, spill=300 * MB)
    assert _code(ev) == ("heap", "shuffle_spill")
    # The same bytes in rows of the same width: partitions.
    ev = _stage(evidence(FIXTURE), read_tasks=2, read_max_bytes=900 * MB,
                read_max_records=900_000, read_rest_bytes=200 * MB, read_rest_records=200_000)
    assert _code(ev) == ("skew_partition", "partitions_too_few")


def test_the_hot_key_job_stays_with_the_heap(evidence):
    """skew_agg as it failed on the cluster, in the stage that reads the shuffle: 51MB
    for two partitions and two cores is 8% of a task's heap, and the heavy partition's
    rows are wide. More partitions never fixed it (0 of 3); 1g did (3 of 3)."""
    ev = _stage(evidence("skew_agg"), num_tasks=2, shuffle_read=51499015, shuffle_input=51499015,
                read_tasks=2, read_max_bytes=32174061, read_max_records=1610,
                read_rest_bytes=19324954, read_rest_records=12425)
    assert ev["config"]["executor_cores"] == 2 and ev["config"]["executor_memory"] == "640m"
    assert _code(ev) == ("heap", "shuffle_spill")
    # ... and in the scan stage, where it died in the other runs.
    ev = _stage(evidence("skew_agg"), num_tasks=7, shuffle_read=0, shuffle_input=0,
                read_tasks=0, read_max_bytes=None, read_max_records=None,
                read_rest_bytes=None, read_rest_records=None)
    assert _code(ev) == ("heap", "shuffle_spill")


def test_one_partition_with_shuffle_input_is_not_an_unsplit_source(evidence):
    """A single reducing task that died before reporting its read looks like a
    one-task scan. Its input says otherwise."""
    assert _code(_stage(evidence(FIXTURE), num_tasks=1)) == ("skew_partition", "partitions_too_few")
    ev = evidence("jdbc_single_partition")                     # the real one-task scan
    assert not ev["history"]["failed_stages"][0].get("shuffle_input")
    assert _code(ev) == ("jdbc_partition", "jdbc_unpartitioned")


def test_an_uneven_stage_is_still_skew_hot_key(evidence):
    ev = _stage(evidence(FIXTURE), shuffle_input=100 * MB, num_tasks=8, spill=200 * MB,
                read_tasks=8, read_max_bytes=60 * MB, read_max_records=600_000,
                read_rest_bytes=5 * MB, read_rest_records=50_000)
    assert _code(ev) == ("skew_partition", "skew_hot_key")


# ---------------------------------------------------------------- the whole run

def test_the_first_adjustment_is_the_partition_count_and_it_is_kept(world):
    _, submitted, d = world["play"]("few_partitions", "r1", {1: FIXTURE, 2: None})
    assert d is None and submitted == [{}, {PARTITIONS: "200"}]
    led = world["ledger"]
    [f] = led.failures
    assert (f["error_code"], f["failure_mode"], f["decision"]) == (
        "skew_partition", "partitions_too_few", "adjust")
    assert [led.outcomes[x["decision_id"]] for x in led.decisions] == ["succeeded"]
    assert JOB_TYPE.classifier_version == "3"


def test_the_job_is_set_up_to_fail_for_its_partition_count():
    jobs = yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())
    job = jobs["jobs"]["few_partitions"]
    assert job["conf"]["spark.sql.shuffle.partitions"] == "2"
    assert job["executor"]["memory"] == "640m" and "cores" not in job["executor"]
    code = (ROOT / "faults" / "jobs" / "few_partitions.py").read_text()
    assert "collect_list" in code and "KEYS = 200" in code
