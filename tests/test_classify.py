"""classify(): collected signals -> error_code / failure_mode."""
import pytest

from remediator.jobtypes.spark.classifier import classify

# What each failure-reproduction job must keep classifying as.
EXPECTED = {
    "udf_oom_killed": ("python_mem", "container_sigkill"),
    "udf_pyspark_memory": ("python_mem", "rlimit_memoryerror"),
    "jdbc_single_partition": ("jdbc_partition", "jdbc_unpartitioned"),
    "skew_agg": ("skew_partition", "skew_hot_key"),
    "ansi_error": ("non_resource", "DIVIDE_BY_ZERO"),
    "driver_broadcast": ("driver", "broadcast_build"),
}


@pytest.mark.parametrize("job", EXPECTED)
def test_reproduction_jobs(evidence, job):
    cls = classify(evidence(job))
    assert (cls["error_code"], cls["failure_mode"]) == EXPECTED[job]
    assert cls["evidence"], "a classification must say what it matched"


def test_error_content_is_first_evidence_line(evidence):
    cls = classify(evidence("jdbc_single_partition"))
    assert cls["evidence"][0].startswith("java.lang.OutOfMemoryError: Java heap space")
    assert cls["error_class"] == "java.lang.OutOfMemoryError"


def _exit52(ev, **log):
    """Make the executors die with a JVM OutOfMemoryError (exit 52)."""
    for e in ev["executors"]:
        e.update(exit_code=52, reason="Error")
    ev["jvm_oom_exit"] = list(ev["executors"])
    ev["log"].update(jvm_oom=True, exit52=True, **log)
    return ev


def _oom_killed(ev):
    for e in ev["executors"]:
        e.update(exit_code=137, reason="OOMKilled")
    ev["oom_killed"] = list(ev["executors"])
    return ev


def test_oomkilled_without_python_is_jvm_overhead(healthy):
    cls = classify(_oom_killed(healthy))
    assert (cls["error_code"], cls["failure_mode"]) == ("jvm_overhead", "container_sigkill")


def test_python_memory_error_wins_over_oomkilled(healthy):
    ev = _oom_killed(healthy)
    ev["log"]["python_memory_error"] = True
    assert classify(ev)["failure_mode"] == "rlimit_memoryerror"


def test_oom_without_executor_exit_52_is_the_driver_heap(healthy):
    healthy["log"]["jvm_oom"] = True
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("driver", "driver_heap")


def test_max_result_size_is_the_driver(healthy):
    healthy["log"]["max_result_size"] = True
    assert classify(healthy)["failure_mode"] == "max_result_size"


def test_executor_heap_without_stage_detail(healthy):
    cls = classify(_exit52(healthy))
    assert (cls["error_code"], cls["failure_mode"]) == ("heap", "generic_heap")


def test_heap_modes(healthy, evidence):
    assert classify(_exit52(healthy, gc_overhead=True))["failure_mode"] == "gc_overhead"

    ev = evidence("skew_agg")
    ev["history"]["failed_stages"][0].update(task_max_ms=4000, task_median_ms=3100)
    assert classify(ev)["failure_mode"] == "shuffle_spill"

    ev = evidence("skew_agg")
    ev["history"]["failed_stages"][0]["spill"] = 0
    ev["history"]["sql_ops"].append("BroadcastExchange")
    assert classify(ev)["failure_mode"] == "broadcast_exchange"


def test_skew_needs_both_a_task_spread_and_spill(evidence):
    cls = classify(evidence("skew_agg"))
    assert cls["evidence"][2:] == [
        "failed stage 2.0 task max 48700ms is 16x the median 3100ms · spill 900MB",
        "shuffle.partitions=8 · executor memory=640m"]

    ev = evidence("skew_agg")                                  # spread, no spill
    ev["history"]["failed_stages"][0]["spill"] = 0
    assert classify(ev)["error_code"] == "heap"

    ev = evidence("skew_agg")                                  # spill, even tasks
    ev["history"]["failed_stages"][0].update(task_max_ms=15400, task_median_ms=3100)
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("heap", "shuffle_spill")
    ev["history"]["failed_stages"][0]["task_max_ms"] = 15500   # 5x the median
    assert classify(ev)["error_code"] == "skew_partition"


def test_skew_is_only_read_from_an_executor_heap_failure(evidence):
    """The same stage shape with a container kill stays a container-memory failure."""
    ev = evidence("skew_agg")
    for e in ev["executors"]:
        e.update(exit_code=137, reason="OOMKilled")
    ev["oom_killed"], ev["jvm_oom_exit"] = list(ev["executors"]), []
    assert classify(ev)["error_code"] == "jvm_overhead"


def test_single_task_stage_without_jdbc_has_no_lever(evidence):
    ev = evidence("jdbc_single_partition")
    ev["history"]["sql_ops"] = ["Scan json", "Execute InsertIntoHadoopFsRelationCommand"]
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("unknown", "unsplit_source")


def test_offheap_allocation(healthy):
    ev = _exit52(healthy, offheap_alloc=True)
    assert classify(ev)["failure_mode"] == "offheap_alloc"
    ev["history"]["sql_has_python"] = True
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("python_mem", "arrow_alloc")


@pytest.mark.parametrize("flag,code", [
    ("kryo_buffer", "serializer_buffer"),
    ("broadcast_timeout", "broadcast_timeout"),
    ("no_space", "disk_space"),
    ("s3_pool", "s3_throttle"),
    ("fetch_failed", "shuffle_fetch"),
    ("heartbeat_timeout", "executor_lost"),
])
def test_non_memory_signals(healthy, flag, code):
    healthy["log"][flag] = True
    assert classify(healthy)["error_code"] == code


def test_fetch_failed_after_an_oom_is_still_a_memory_failure(healthy):
    """FetchFailed is also logged as a consequence of an executor OOM."""
    ev = _exit52(healthy, fetch_failed=True, heartbeat_timeout=True)
    assert classify(ev)["error_code"] == "heap"


def test_known_exception_without_error_class_is_non_resource(healthy):
    healthy["log"]["non_resource_exception"] = "AnalysisException"
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("non_resource", "AnalysisException")


def test_driver_failed_with_no_executors(healthy):
    healthy["executors"] = []
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("driver", "driver_only")


def test_no_signal_is_unknown_and_keeps_the_exceptions(healthy):
    healthy["log"]["exceptions"] = [{"class": "java.io.IOException", "message": "boom"}]
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("unknown", None)
    assert "exception java.io.IOException: boom" in cls["evidence"]
