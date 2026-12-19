"""classify(): collected signals -> error_code / failure_mode."""
import pytest

from remediator import rules
from remediator.jobtypes.spark import collector, patterns
from remediator.jobtypes.spark.classifier import classify, current_value
from tests.conftest import NAMED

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


# ---------------------------------------------------------------- types detected by name

@pytest.mark.parametrize("fixture", NAMED)
def test_named_types(evidence, ruleset, fixture):
    code, mode, action = NAMED[fixture]
    ev = evidence(fixture)
    cls = classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == (code, mode)
    assert cls["evidence"], "a classification must say what it matched"
    sug = rules.choose(code, *ruleset(code), ev["config"], mode, current_value)
    assert sug["action"] == action


def test_every_seeded_named_type_has_a_fixture(ruleset):
    seeded = {s[0] for s in patterns.SIGNATURES} | {
        "image_pull", "pod_unschedulable", "quota_exceeded", "pod_evicted"}
    # permission_denied, auth_rejected, connection_lost, hdfs_safemode and the two memory
    # settings are read by name too, and tested in test_named_modes and
    # test_spark_conditions_read_by_name
    assert seeded - {"permission_denied", "auth_rejected", "connection_lost", "hdfs_safemode", "host_unreachable",                     "heap", "driver"} == {code for code, _, _ in NAMED.values()}
    assert all(ruleset(code)[1] for code in seeded)


@pytest.mark.parametrize("fixture", NAMED)
def test_named_fixtures_hold_what_the_collector_would_extract(evidence, fixture):
    """The excerpt is the log's error lines; parsing it again must give the same content."""
    log = evidence(fixture)["log"]
    again = collector.parse_log(log["excerpt"])
    assert again["exceptions"] == log["exceptions"]
    assert again["error_classes"] == log["error_classes"]


def test_python_import_error_is_read_from_the_traceback():
    log = collector.parse_log(
        "Traceback (most recent call last):\n"
        '  File "/opt/spark/work-dir/job.py", line 6, in <module>\n'
        "    import pyarrow.dataset as ds\n"
        "ModuleNotFoundError: No module named 'pyarrow'\n")
    assert log["python_exc"] == {"class": "ModuleNotFoundError",
                                 "message": "No module named 'pyarrow'"}
    assert patterns.find(log) == {"dependency_missing": (
        "python_import", "ModuleNotFoundError: No module named 'pyarrow'")}


def _with(ev, cls, message):
    """Add an exception to the log; to a log that shows what the driver died with, as one
    of its causes."""
    e = {"class": cls, "message": message}
    ev["log"]["exceptions"].append(e)
    chain = patterns.terminal(ev["log"])
    if chain:
        ev["log"]["failing_chain"] = [*chain, e]
    return ev


@pytest.mark.parametrize("cls,message,expected", [
    ("java.lang.NoSuchMethodError", "'void org.apache.iceberg.Foo.bar()'",
     ("dependency_missing", "binary_incompatible")),
    ("org.apache.spark.SparkException", "Job aborted: java.lang.NoClassDefFoundError: a/B",
     ("dependency_missing", "class_not_found")),
    ("org.apache.iceberg.exceptions.ValidationException",
     "Found conflicting files that can contain records matching true",
     ("commit_conflict", "validation_conflict")),
    ("org.apache.iceberg.exceptions.ForbiddenException", "Forbidden: not allowed",
     ("permission_denied", "rest_403")),
    ("org.apache.iceberg.exceptions.NotAuthorizedException", "Not authorized: Unauthorized",
     ("auth_rejected", "rest_401")),
    ("software.amazon.awssdk.services.s3.model.S3Exception",
     "The provided token has expired. (Service: S3, Status Code: 400)",
     ("auth_expired", "storage_token_expired")),
    ("org.apache.iceberg.exceptions.ServiceUnavailableException", "Service unavailable",
     ("commit_state_unknown", "rest_503")),
    ("java.io.FileNotFoundException", "No such file or directory: s3a://lake/orders/dt=2026-11-20",
     ("source_missing", "path_not_found")),
    ("java.net.SocketException", "Connection reset", ("connection_lost", "connection_reset")),
    ("java.net.SocketTimeoutException", "Read timed out", ("connection_lost", "socket_timeout")),
    ("org.apache.hadoop.hdfs.server.namenode.SafeModeException",
     "Cannot create file. Name node is in safe mode.", ("hdfs_safemode", "name_node_safe_mode")),
    ("io.fabric8.kubernetes.client.KubernetesClientException",
     'pods "x-exec-1" is forbidden: exceeded quota: spark-quota, requested: limits.memory=1433Mi',
     ("quota_exceeded", "executor")),
])
def test_named_modes(healthy, cls, message, expected):
    got = classify(_with(healthy, cls, message))
    assert (got["error_code"], got["failure_mode"]) == expected


def test_a_validation_error_that_is_not_a_conflict_is_left_alone(healthy):
    ev = _with(healthy, "org.apache.iceberg.exceptions.ValidationException",
               "Cannot find field 'amount' in struct")
    assert classify(ev)["error_code"] == "unknown"


def test_a_lost_local_file_is_not_a_missing_source(healthy):
    """A shuffle file that vanished with its executor is a consequence, not an input."""
    ev = _with(healthy, "java.io.FileNotFoundException",
               "/var/data/spark-1f/blockmgr-7a/0c/shuffle_0_41_0.index (No such file or directory)")
    assert classify(ev)["error_code"] == "unknown"


@pytest.mark.parametrize("fixture", ["commit_conflict", "network_connection_refused",
                                     "path_not_found", "class_not_found"])
def test_a_memory_signal_wins_over_every_named_type(evidence, fixture):
    """A dying executor leaves resets, lost files and failed commits behind it."""
    ev = evidence(fixture)
    ev["executors"] = ev["executors"] or [{"pod_name": "x-exec-1", "executor_id": "1"}]
    assert classify(_exit52(ev))["error_code"] == "heap"
    ev = _oom_killed(evidence(fixture))
    if ev["executors"]:
        assert classify(ev)["error_code"] in ("jvm_overhead", "python_mem")


def test_a_deterministic_cause_wins_over_a_transient_one(evidence):
    ev = _with(evidence("commit_conflict"), "java.lang.ClassNotFoundException", "a.B")
    assert classify(ev)["error_code"] == "dependency_missing"
    ev = _with(evidence("s3_slowdown"), "org.apache.iceberg.exceptions.CommitStateUnknownException",
               "Service failed: 504")
    assert classify(ev)["error_code"] == "commit_state_unknown"


def test_catalog_error_is_not_read_as_a_bare_network_error(evidence):
    """The catalog fixture also says 'Connection refused'; the more specific type wins."""
    found = patterns.find(evidence("catalog_unavailable")["log"])
    assert {"catalog_unavailable", "network_transient"} <= set(found)


def test_network_error_next_to_a_fetch_failure_keeps_the_shuffle_lever(evidence):
    ev = evidence("network_connection_refused")
    ev["log"]["fetch_failed"] = True
    ev["log"]["exceptions"].append({"class": "org.apache.spark.shuffle.FetchFailedException",
                                    "message": "Failed to connect to host-1/10.0.0.5:7337"})
    assert classify(ev)["error_code"] == "shuffle_fetch"


# ---------------------------------------------------------------- cross-review (docs/evaluation.md)
# Each of these was read as a plain retry or a setting to move; the review found the
# request may have landed, or that the setting cannot help. They are read, and escalate.

@pytest.mark.parametrize("cls,message", [
    ("java.net.UnknownHostException", "source-db.data.svc.cluster.local"),
    ("java.net.NoRouteToHostException", "No route to host"),
    ("org.apache.hadoop.ipc.StandbyException", "Operation category READ is not supported in state standby"),
    ("org.apache.iceberg.exceptions.RESTException", "Error occurred while processing GET request"),
])
def test_names_the_review_found_unsafe_to_retry_are_not_read_as_transient(healthy, cls, message):
    assert classify(_with(healthy, cls, message))["error_code"] not in (
        "network_transient", "catalog_unavailable")


def test_a_fetch_failure_without_a_failed_transfer_keeps_no_shuffle_lever(healthy):
    """A block that is gone is not brought back by more fetch retries."""
    ev = _with(healthy, "org.apache.spark.shuffle.FetchFailedException",
               "Missing an output location for shuffle 3")
    ev["log"]["fetch_failed"] = True
    assert classify(ev)["error_code"] != "shuffle_fetch"


@pytest.mark.parametrize("flag", ["node_lost", "executor_lost_failure"])
def test_a_lost_executor_alone_does_not_move_the_network_timeout(healthy, flag):
    """Only a heartbeat timeout says a longer timeout would have helped."""
    healthy["log"][flag] = True
    assert classify(healthy)["error_code"] != "executor_lost"


def test_eviction_is_not_read_as_a_container_oom(evidence):
    """An evicted pod exits 137 too. Without the eviction it is the old reading."""
    ev = evidence("executor_evicted")
    assert ev["oom_killed"] and ev["log"]["fetch_failed"]
    assert classify(ev)["error_code"] == "pod_evicted"
    for e in ev["executors"] + ev["oom_killed"]:
        e.update(pod_reason=None, disruption=None)
    assert classify(ev)["error_code"] == "jvm_overhead"

    ev = evidence("executor_evicted")                 # the kernel did kill it for its limit
    ev["oom_killed"][0]["reason"] = "OOMKilled"
    assert classify(ev)["error_code"] == "jvm_overhead"


def test_driver_eviction_and_preemption(healthy):
    healthy["driver"].update(disruption="PreemptionByScheduler")
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("pod_evicted", "driver_evicted")


def test_one_pending_executor_did_not_stop_the_job(evidence, healthy):
    msg = "0/3 nodes are available: 3 Insufficient memory."
    healthy["executors"][0]["unschedulable"] = msg
    assert classify(healthy)["error_code"] == "unknown"
    healthy["executors"][1]["unschedulable"] = msg
    cls = classify(healthy)
    assert (cls["error_code"], cls["failure_mode"]) == ("pod_unschedulable", "executor_pending")


def test_python_import_error_is_no_longer_read_as_a_driver_memory_problem(evidence):
    """The driver failed with no executors; that alone used to mean driver/driver_only."""
    ev = evidence("python_module_not_found")
    assert not ev["executors"] and ev["driver"]["exit_code"] == 1
    assert classify(ev)["error_code"] == "dependency_missing"
    ev["log"]["python_exc"] = {}
    assert (classify(ev)["error_code"], classify(ev)["failure_mode"]) == ("driver", "driver_only")


def test_pod_signal_reads_why_a_pod_never_ran():
    def pod(status):
        return {"metadata": {"name": "p", "labels": {"spark-role": "driver"}}, "status": status}
    sig = collector.pod_signal(pod({"phase": "Pending", "conditions": [
        {"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
         "message": "0/3 nodes are available: 3 Insufficient memory."}]}))
    assert sig["unschedulable"] == "0/3 nodes are available: 3 Insufficient memory."
    assert (sig["phase"], sig["exit_code"], sig["waiting_reason"]) == ("Pending", None, None)

    sig = collector.pod_signal(pod({"phase": "Pending", "containerStatuses": [
        {"state": {"waiting": {"reason": "ErrImagePull"}}}]}))
    assert (sig["waiting_reason"], sig["unschedulable"]) == ("ErrImagePull", None)

    sig = collector.pod_signal(pod({"phase": "Failed", "reason": "Evicted",
                                    "message": "The node was low on resource: memory.",
                                    "conditions": [{"type": "DisruptionTarget", "status": "True",
                                                    "reason": "TerminationByKubelet"},
                                                   {"type": "PodScheduled", "status": "True"}]}))
    assert (sig["pod_reason"], sig["disruption"], sig["unschedulable"]) == (
        "Evicted", "TerminationByKubelet", None)

    sig = collector.pod_signal(pod({"phase": "Succeeded", "containerStatuses": [
        {"state": {"terminated": {"exitCode": 0, "reason": "Completed"}}}]}))
    assert (sig["exit_code"], sig["pod_reason"], sig["disruption"]) == (0, None, None)


@pytest.mark.parametrize("condition,expected", [
    ("CANNOT_LOAD_FUNCTION_CLASS", ("dependency_missing", "class_not_found")),
    ("AVRO_DATA_SOURCE_NOT_ENABLED", ("dependency_missing", "library_not_loaded")),
    ("MALFORMED_VARIANT", ("data_format", "bad_input")),
    ("INVALID_VARIANT_FROM_PARQUET.MISSING_FIELD", ("data_format", "bad_input")),
    ("INVALID_EXECUTOR_MEMORY.CONFIG_MEMORY", ("heap", "invalid_executor_memory")),
    ("INVALID_DRIVER_MEMORY.SYSTEM_MEMORY", ("driver", "invalid_driver_memory")),
])
def test_spark_conditions_read_by_name(healthy, condition, expected):
    """Conditions the catalog review settled: the condition's own name says what to do."""
    from remediator.jobtypes.spark import collector
    text = (f"org.apache.spark.SparkException: [{condition}] something about it\n")
    healthy["log"] = {**healthy["log"], **collector.parse_log(text), "excerpt": text}
    got = classify(healthy)
    assert (got["error_code"], got["failure_mode"]) == expected


OOM_CONDITIONS = ("AGGREGATE_OUT_OF_MEMORY", "POINTER_ARRAY_OUT_OF_MEMORY",
                  "CANNOT_LOAD_STATE_STORE.HDFS_STORE_PROVIDER_OUT_OF_MEMORY")


def _named_oom(healthy, condition, extra=""):
    from remediator.jobtypes.spark import collector
    text = f"org.apache.spark.SparkException: [{condition}] No enough memory{extra}\n"
    healthy["log"] = {**healthy["log"], **collector.parse_log(text), "excerpt": text}
    return healthy


@pytest.mark.parametrize("condition", OOM_CONDITIONS)
def test_an_oom_condition_alone_does_not_raise_memory(healthy, condition):
    """The name does not say heap or native memory: a person decides, nothing is raised."""
    got = classify(_named_oom(healthy, condition))
    assert (got["error_code"], got["failure_mode"]) == ("unknown", "oom_condition_unspecified")
    assert got["error_code"] != "heap"


@pytest.mark.parametrize("condition", OOM_CONDITIONS)
@pytest.mark.parametrize("words", ["Java heap space", "GC overhead limit exceeded"])
def test_an_oom_condition_with_the_jvms_words_is_the_heap(healthy, condition, words):
    got = classify(_named_oom(healthy, condition, f" ({words})"))
    assert (got["error_code"], got["failure_mode"]) == ("heap", "oom_condition")


@pytest.mark.parametrize("condition", OOM_CONDITIONS)
def test_an_oom_condition_with_a_container_kill_is_the_overhead_not_the_heap(healthy, condition):
    got = classify(_oom_killed(_named_oom(healthy, condition)))
    assert (got["error_code"], got["failure_mode"]) == ("jvm_overhead", "container_sigkill")


STANDALONE_OOM = (
    "26/12/18 19:02:31 WARN TaskSetManager: Lost task 1.0 in stage 2.0 (TID 33) "
    "(127.0.0.1 executor 1): java.lang.OutOfMemoryError: Java heap space\n"
    "\tat org.apache.spark.sql.execution.UnsafeRowSerializerInstance.next(UnsafeRowSerializer.scala:125)\n")


def test_a_task_lost_to_an_executor_oom_is_the_executors_heap_not_the_drivers():
    """On Standalone or YARN there is no pod exit code: the driver log's own line says
    the OutOfMemoryError was in an executor."""
    assert collector.parse_log(STANDALONE_OOM)["exit52"] is True


def test_an_oom_in_the_driver_itself_is_not_an_executor_exit():
    log = ("Exception in thread \"main\" java.lang.OutOfMemoryError: Java heap space\n"
           "\tat java.base/java.util.Arrays.copyOf(Arrays.java:3481)\n")
    assert collector.parse_log(log)["exit52"] is False


# ---------------------------------------------------------------- unread block data

UNREAD = {"class": "org.apache.spark.SparkException", "message": (
    "Job aborted due to stage failure: Exception while getting task result: "
    "java.lang.IllegalStateException: unread block data")}


def _unread(ev, driver_memory):
    ev["log"]["exceptions"] = [UNREAD]
    ev["config"]["driver_memory"] = driver_memory
    return ev


@pytest.mark.parametrize("memory, got", [
    ("256m", ("driver", "result_unread_block")), ("512m", ("driver", "result_unread_block")),
    ("512", ("driver", "result_unread_block")),
    ("513m", ("unknown", None)), ("1g", ("unknown", None)), (None, ("unknown", None))])
def test_unread_block_data_is_the_driver_heap_only_when_the_heap_is_tiny(healthy, memory, got):
    """config_validation: with a driver heap of 512m or less the message is the heap running
    out inside the result getter. On a larger heap it is as often a serializer or version
    mismatch, which memory does not touch."""
    cls = classify(_unread(healthy, memory))
    assert (cls["error_code"], cls["failure_mode"]) == got


def test_unread_block_data_is_not_read_when_an_executor_died_of_its_heap(healthy):
    ev = _exit52(_unread(healthy, "512m"))
    assert classify(ev)["error_code"] == "heap"
