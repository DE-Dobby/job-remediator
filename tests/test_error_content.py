"""Which exception is recorded as a failure's error_class / error_text.

It has to be the one the job died with, not the first one in the log: libraries log
exceptions that fail nothing (Iceberg probing for an optional module at INFO).
"""
import pathlib

import pytest

from remediator.jobtypes.spark import classifier, collector
from tests.conftest import JOBS, NAMED

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
REAL_LOG = (FIXTURES / "iceberg_commit_conflict.driver.log").read_text()
COMMIT_FAILED = "org.apache.iceberg.exceptions.CommitFailedException"


def test_the_real_commit_conflict_log_records_the_commit_failure(evidence):
    """The driver log of a writer that lost its commit (a real run, see conftest.py)."""
    log = collector.parse_log(REAL_LOG)
    # The harmless one is still there, and still first.
    assert log["exceptions"][0] == {"class": "java.lang.NoSuchMethodException",
                                    "message": "Cannot find method: register"}
    assert log["error_class"] == COMMIT_FAILED
    assert log["error_text"].startswith("Cannot commit repro.orders: metadata location ")
    assert log["failing_exception"]["class"] == COMMIT_FAILED
    assert log["first_error"].startswith(f"{COMMIT_FAILED}: Cannot commit repro.orders")
    ev = evidence("iceberg_commit_conflict")
    assert ev["log"] == log                    # the fixture is this log, parsed
    cls = classifier.classify(ev)
    assert (cls["error_code"], cls["error_class"]) == ("commit_conflict", COMMIT_FAILED)
    assert cls["evidence"][0].startswith(f"{COMMIT_FAILED}: Cannot commit repro.orders")


PY4J = """26/12/09 05:34:04 INFO Registry: Unable to call register: java.lang.NoSuchMethodException: Cannot find method: register
26/12/09 05:34:05 WARN Tasks: Retrying task after failure: java.net.SocketTimeoutException: Read timed out
Traceback (most recent call last):
  File "/opt/jobs/job.py", line 70, in main
    rows.writeTo(TABLE).overwritePartitions()
py4j.protocol.Py4JJavaError: An error occurred while calling o68.overwritePartitions.
: org.apache.iceberg.exceptions.CommitFailedException: Cannot commit repro.orders: metadata location a has changed from b
\tat org.apache.iceberg.jdbc.JdbcTableOperations.doCommit(JdbcTableOperations.java:205)
"""
JVM = """26/12/09 05:34:04 WARN Client: retrying: java.net.ConnectException: Connection refused
Exception in thread "main" java.lang.IllegalStateException: Cannot start the job
\tat com.acme.Main.main(Main.scala:12)
"""


def test_a_pyspark_driver_died_with_the_java_exception_under_py4j():
    assert collector.failing_exception(PY4J.splitlines()) == {
        "class": COMMIT_FAILED,
        "message": "Cannot commit repro.orders: metadata location a has changed from b"}
    log = collector.parse_log(PY4J)
    assert (log["error_class"], log["error_text"]) == (
        COMMIT_FAILED, "Cannot commit repro.orders: metadata location a has changed from b")
    assert len(log["exceptions"]) == 4         # nothing is dropped from the list


def test_a_jvm_driver_died_with_the_exception_in_thread_main():
    log = collector.parse_log(JVM)
    assert (log["error_class"], log["error_text"]) == (
        "java.lang.IllegalStateException", "Cannot start the job")


def test_the_last_failure_chain_wins():
    twice = PY4J + PY4J.replace("CommitFailedException", "ValidationException")
    assert collector.failing_exception(twice.splitlines())["class"].endswith("ValidationException")


def test_without_a_failure_chain_the_first_real_exception_is_kept():
    """An executor OOM: nothing says what the driver died with, so as before."""
    text = ("26/11/20 03:00:00 ERROR TaskSchedulerImpl: Lost executor 1: "
            "org.apache.spark.SparkException: Job 0 cancelled because SparkContext was shut down\n"
            "26/11/20 03:00:01 ERROR Executor: java.lang.OutOfMemoryError: Java heap space\n")
    log = collector.parse_log(text)
    assert log["failing_exception"] == {}
    assert (log["error_class"], log["error_text"]) == ("java.lang.OutOfMemoryError", "Java heap space")


def test_a_failure_chain_that_only_says_job_aborted_falls_back_to_the_cause():
    text = ("26/11/20 03:00:01 ERROR Executor: java.lang.OutOfMemoryError: Java heap space\n"
            "py4j.protocol.Py4JJavaError: An error occurred while calling o50.save.\n"
            ": org.apache.spark.SparkException: Job aborted due to stage failure: Task 0 failed\n")
    log = collector.parse_log(text)
    assert log["failing_exception"]["class"] == "org.apache.spark.SparkException"
    assert log["error_class"] == "java.lang.OutOfMemoryError"


def test_a_python_exception_still_gives_the_python_error():
    text = ("Traceback (most recent call last):\n"
            '  File "/opt/jobs/udf.py", line 9, in widen\n'
            "numpy.core._exceptions._ArrayMemoryError: Unable to allocate 153. MiB\n"
            "py4j.protocol.Py4JJavaError: An error occurred while calling o50.save.\n"
            ": org.apache.spark.api.python.PythonException: Traceback (most recent call last):\n")
    log = collector.parse_log(text)
    assert log["error_class"] == "numpy.core._exceptions._ArrayMemoryError"
    assert log["python_memory_error"] is True


def test_a_spark_error_condition_still_comes_first():
    text = PY4J + '{"errorClass": "DIVIDE_BY_ZERO"}\n'
    assert collector.parse_log(text)["error_class"] == "DIVIDE_BY_ZERO"


# What each fixture records. The classification of none of them changed; for the four
# marked "was py4j" the stored log named py4j's wrapper ("An error occurred while calling
# o44.table."), and the exception it wraps is recorded instead.
ERROR_CLASS = {
    "ansi_error": "DIVIDE_BY_ZERO",
    "driver_broadcast": "org.apache.spark.sql.errors.SparkOutOfMemoryError",
    "jdbc_single_partition": "java.lang.OutOfMemoryError",
    "skew_agg": "java.lang.OutOfMemoryError",
    "partitions_8": "java.lang.OutOfMemoryError",
    "udf_oom_killed": "org.apache.spark.SparkException",
    "udf_pyspark_memory": "numpy.core._exceptions._ArrayMemoryError",
    "auth_expired": "software.amazon.awssdk.services.s3.model.S3Exception",           # was py4j
    "catalog_unavailable": "org.apache.iceberg.exceptions.RESTException",        # was py4j
    "commit_conflict": COMMIT_FAILED,                                            # was py4j
    "network_connection_refused": "org.postgresql.util.PSQLException",                 # was py4j
    "commit_state_unknown": "org.apache.iceberg.exceptions.CommitStateUnknownException",
    "class_not_found": "java.lang.RuntimeException",
    "executor_evicted": "org.apache.spark.shuffle.FetchFailedException",
    "path_not_found": "PATH_NOT_FOUND",
    "s3_slowdown": "org.apache.hadoop.fs.s3a.AWSServiceThrottledException",
    "schema_mismatch": "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
    "driver_unschedulable": None, "image_pull_backoff": None,
    "python_module_not_found": None, "quota_exceeded": None,
    "iceberg_commit_conflict": COMMIT_FAILED,          # was NoSuchMethodException
}


def test_every_fixture_is_listed():
    assert set(ERROR_CLASS) == set(JOBS) | set(NAMED) | {"iceberg_commit_conflict"}


@pytest.mark.parametrize("fixture", sorted(ERROR_CLASS))
def test_recorded_error_class_of_each_fixture(evidence, fixture):
    cls = classifier.classify(evidence(fixture))
    assert cls["error_class"] == ERROR_CLASS[fixture]
    assert not (cls["error_class"] or "").endswith("Py4JJavaError")
    if fixture in NAMED:
        assert (cls["error_code"], cls["failure_mode"]) == NAMED[fixture][:2]


def test_a_log_parsed_before_this_change_is_unwrapped_at_classification(evidence):
    """Stored failures keep their old parse; `make reclassify` gives them the real error."""
    ev = evidence("commit_conflict")
    assert ev["log"]["error_class"] == "py4j.protocol.Py4JJavaError"
    assert "failing_exception" not in ev["log"]
    cls = classifier.classify(ev)
    assert cls["error_text"].startswith("Commit failed: Requirement failed")
    # A wrapper with nothing after it stays as it is: there is nothing better to say.
    ev["log"]["exceptions"] = ev["log"]["exceptions"][:1]
    assert classifier.classify(ev)["error_class"] == "py4j.protocol.Py4JJavaError"
