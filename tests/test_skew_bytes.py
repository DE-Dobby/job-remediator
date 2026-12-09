"""Skew is read from the bytes each partition read from the shuffle, not from task times.

On the first cluster run (k3d, 2026-12-09) skew_agg was skew_partition in one run and
heap in the next, on the same input: the test was max/median of the task durations, and
those are noise (see collector.task_read_spread). The task numbers below are that run's.
"""
import pytest

from remediator.jobtypes.spark import collector
from remediator.jobtypes.spark.classifier import classify

MB = 2**20


def _task(index, attempt, status, duration, read=0, records=0, local=0):
    """A task as the History Server's `?details=true` returns it (only what is read)."""
    return {"index": index, "attempt": attempt, "status": status, "duration": duration,
            "taskMetrics": {"shuffleReadMetrics": {
                "remoteBytesRead": read, "localBytesRead": local, "recordsRead": records}}}


# The reduce stage of skew_agg as it failed on the cluster: two partitions after
# coalescing; the one with the hot key died of the OOM, then three attempts were refused
# by the executor that was shutting down.
REDUCE_STAGE = [
    _task(0, 0, "SUCCESS", 662, local=19324954, records=12425),
    _task(1, 0, "FAILED", 1432, local=32174061, records=1610),
    _task(1, 1, "FAILED", 8), _task(1, 2, "FAILED", 5), _task(1, 3, "FAILED", 5),
]


def test_the_spread_counts_each_partition_once_and_ignores_attempts_that_never_ran():
    assert collector.task_read_spread(REDUCE_STAGE) == {
        "read_tasks": 2, "read_max_bytes": 32174061, "read_max_records": 1610,
        "read_rest_bytes": 19324954, "read_rest_records": 12425}
    # Remote and local bytes are one number; the heaviest attempt of a partition counts.
    retried = [_task(0, 0, "FAILED", 900, read=10 * MB, records=10),
               _task(0, 1, "SUCCESS", 40, read=30 * MB, local=10 * MB, records=40),
               _task(1, 0, "SUCCESS", 30, read=4 * MB, records=4),
               _task(2, 0, "SUCCESS", 30, read=6 * MB, records=6)]
    assert collector.task_read_spread(retried) == {
        "read_tasks": 3, "read_max_bytes": 40 * MB, "read_max_records": 40,
        "read_rest_bytes": 5 * MB, "read_rest_records": 5}


def test_a_stage_that_reads_no_shuffle_has_no_spread():
    scan = [_task(i, 0, "FAILED", 3000) for i in range(7)]
    assert collector.task_read_spread(scan) == {
        "read_tasks": 0, "read_max_bytes": None, "read_max_records": None,
        "read_rest_bytes": None, "read_rest_records": None}
    assert collector.task_read_spread([])["read_tasks"] == 0


def _with_spread(ev, tasks=None, **stage):
    """Give the fixture's failed stage the byte spread (and anything else) of a run."""
    s = ev["history"]["failed_stages"][0]
    s.update(collector.task_read_spread(tasks or []))
    s.update(stage)
    return ev


def _code(ev):
    cls = classify(ev)
    return cls["error_code"], cls["failure_mode"]


@pytest.mark.parametrize("task_max_ms,task_median_ms", [
    (1432, 8),          # as collected: the median is a refused attempt -> 179x
    (3936, 1822),       # another run of the same job -> 2x
    (48700, 3100),      # the slow machine the fixture came from -> 16x
])
def test_the_same_bytes_classify_the_same_whatever_the_task_times(evidence, task_max_ms,
                                                                   task_median_ms):
    """skew_agg on the cluster: the hot key's partition is heavy because its rows are
    wide (a collect_list arrives as one row per key), not because it holds more of them.
    More partitions cannot split a row, so this is the heap's to fix - every time."""
    ev = _with_spread(evidence("skew_agg"), REDUCE_STAGE, num_tasks=2, shuffle_read=51499015,
                      task_max_ms=task_max_ms, task_median_ms=task_median_ms)
    assert _code(ev) == ("heap", "shuffle_spill")


def test_a_scan_side_failure_is_not_skew(evidence):
    """The other place skew_agg dies: the stage before the shuffle. No partitions there."""
    ev = _with_spread(evidence("skew_agg"), None, num_tasks=7, shuffle_read=0,
                      task_max_ms=48700, task_median_ms=3100)
    assert _code(ev) == ("heap", "shuffle_spill")


def _partitions(sizes_mb, records):
    return [_task(i, 0, "SUCCESS", 100, read=int(mb * MB), records=n)
            for i, (mb, n) in enumerate(zip(sizes_mb, records))]


def test_one_partition_holding_most_of_the_rows_is_skew(evidence):
    tasks = _partitions([900, 40, 35, 45, 38, 42, 40, 36], [9_000_000] + [400_000] * 7)
    ev = _with_spread(evidence("skew_agg"), tasks, task_max_ms=900, task_median_ms=800)
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("skew_partition", "skew_hot_key")
    assert cls["evidence"][2:] == [
        "failed stage 2.0 heaviest partition read 900MB, 22x the median 40MB of the other 7 "
        "· spill 900MB",
        "shuffle.partitions=8 · executor memory=640m"]


def test_skew_holds_with_two_partitions_and_at_the_ratio(evidence):
    """Adaptive execution coalesces the small partitions: two tasks are still a spread."""
    ev = _with_spread(evidence("skew_agg"), _partitions([500, 100], [5_000_000, 1_000_000]))
    assert _code(ev) == ("skew_partition", "skew_hot_key")              # exactly 5x
    ev = _with_spread(evidence("skew_agg"), _partitions([499, 100], [4_990_000, 1_000_000]))
    assert _code(ev) == ("heap", "shuffle_spill")


def test_even_partitions_wide_rows_and_no_spill_are_the_heap(evidence):
    even = _partitions([110, 100, 95, 105], [1_000_000] * 4)
    assert _code(_with_spread(evidence("skew_agg"), even)) == ("heap", "shuffle_spill")
    # 9x the bytes in a fraction of the records: a few huge rows.
    wide = _partitions([900, 100, 100, 100], [500, 1_000_000, 1_000_000, 1_000_000])
    assert _code(_with_spread(evidence("skew_agg"), wide)) == ("heap", "shuffle_spill")
    # Uneven partitions that never spilled did not fail for their size.
    skew = _partitions([900, 40, 40, 40], [9_000_000] + [400_000] * 3)
    assert _code(_with_spread(evidence("skew_agg"), skew, spill=0))[0] == "heap"
    # A single partition has nothing to be compared with.
    assert _code(_with_spread(evidence("skew_agg"), _partitions([900], [9_000_000])))[0] == "heap"


def test_evidence_stored_before_the_byte_spread_keeps_the_time_test(evidence):
    """The shipped fixture has task times only; it classifies as it always did."""
    ev = evidence("skew_agg")
    assert "read_max_bytes" not in ev["history"]["failed_stages"][0]
    assert _code(ev) == ("skew_partition", "skew_hot_key")


def test_history_signals_carry_the_spread(monkeypatch):
    def history(path):
        if path.endswith("stages?status=FAILED"):
            return [{"stageId": 3, "attemptId": 0, "numTasks": 2, "shuffleReadBytes": 51499015,
                     "memoryBytesSpilled": 327864056, "diskBytesSpilled": 35262632,
                     "failureReason": "Job aborted due to stage failure"}]
        if "stages/3/0" in path:
            return {"tasks": {str(i): t for i, t in enumerate(REDUCE_STAGE)}}
        return []
    monkeypatch.setattr(collector, "history", history)
    [stage] = collector.history_signals("app-1")["failed_stages"]
    assert (stage["read_max_bytes"], stage["read_rest_bytes"], stage["read_tasks"]) == (
        32174061, 19324954, 2)
    assert (stage["task_max_ms"], stage["task_median_ms"]) == (1432, 8)   # still recorded
