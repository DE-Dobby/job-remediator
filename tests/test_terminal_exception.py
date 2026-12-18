"""A failure detected by name is classified from the exception the driver died with.

A driver log also holds exceptions that ended nothing: a class probed for, a commit
retried, a host looked up again. They must not name the failure when the log shows what
the job died with; when it does not, every exception in the log is read, as before.
"""
from remediator.jobtypes.spark import collector, patterns
from remediator.jobtypes.spark.classifier import classify

PROBE = ("26/12/14 03:00:01 WARN Utils: optional class not loaded: "
         "java.lang.ClassNotFoundException: org.apache.hadoop.fs.s3a.Optional\n")
RETRIED = ("26/12/14 03:00:05 WARN SnapshotProducer: Retrying commit: "
           "org.apache.iceberg.exceptions.CommitFailedException: Cannot commit repro.orders: "
           "metadata location a has changed from b\n")
UNKNOWN_HOST = ("py4j.protocol.Py4JJavaError: An error occurred while calling o68.save.\n"
                ": org.apache.spark.SparkException: Job aborted due to stage failure: "
                "Task 3 failed\n"
                "\tat org.apache.spark.scheduler.DAGScheduler.abortStage(DAGScheduler.scala:2898)\n"
                "Caused by: java.net.ConnectException: Connection refused (Connection refused)\n"
                "\tat java.net.InetAddress.getAllByName0(InetAddress.java:1281)\n")
COMMIT_FAILED = ("py4j.protocol.Py4JJavaError: An error occurred while calling o68.overwritePartitions.\n"
                 ": org.apache.iceberg.exceptions.CommitFailedException: Cannot commit "
                 "repro.orders: metadata location a has changed from b\n"
                 "\tat org.apache.iceberg.jdbc.JdbcTableOperations.doCommit(JdbcTableOperations.java:205)\n")


def _classify(healthy, text):
    ev = healthy
    ev["log"] = {**ev["log"], **collector.parse_log(text), "excerpt": text}
    got = classify(ev)
    return got["error_code"], got["failure_mode"]


def test_a_class_probed_earlier_does_not_name_a_commit_conflict(healthy):
    """Read over every exception, the missing class would win: it is deterministic."""
    log = collector.parse_log(PROBE + COMMIT_FAILED)
    assert "dependency_missing" in patterns.find(log)
    assert _classify(healthy, PROBE + COMMIT_FAILED) == ("commit_conflict", "commit_failed")


def test_a_commit_retried_earlier_does_not_name_a_network_failure(healthy):
    assert _classify(healthy, RETRIED + UNKNOWN_HOST) == ("network_transient", "connection_refused")


def test_the_cause_under_the_terminal_exception_is_read():
    chain = collector.parse_log(UNKNOWN_HOST)["failing_chain"]
    assert [e["class"] for e in chain] == ["org.apache.spark.SparkException",
                                           "java.net.ConnectException"]


def test_without_a_terminal_exception_every_exception_is_read(healthy):
    """An executor that lost its host, and nothing saying what the driver died with."""
    text = PROBE.replace("WARN", "ERROR")
    assert collector.parse_log(text)["failing_chain"] == []
    assert _classify(healthy, text) == ("dependency_missing", "class_not_found")


def test_a_python_traceback_caught_earlier_is_not_what_the_driver_died_with(healthy):
    caught = ("Traceback (most recent call last):\n"
              '  File "/opt/jobs/job.py", line 3, in <module>\n'
              "    import fastjson\n"
              "ModuleNotFoundError: No module named 'fastjson'\n"
              "26/12/14 03:00:00 INFO job: falling back to json\n")
    assert _classify(healthy, caught + COMMIT_FAILED) == ("commit_conflict", "commit_failed")


def test_a_python_traceback_the_log_ends_with_is_what_the_driver_died_with(healthy):
    text = (PROBE + "Traceback (most recent call last):\n"
            '  File "/opt/jobs/job.py", line 6, in <module>\n'
            "    import pyarrow.dataset as ds\n"
            "ModuleNotFoundError: No module named 'pyarrow'\n"
            "26/12/14 03:00:09 INFO ShutdownHookManager: Shutdown hook called\n")
    assert collector.parse_log(text)["failing_chain"] == [
        {"class": "ModuleNotFoundError", "message": "No module named 'pyarrow'"}]
    assert _classify(healthy, text) == ("dependency_missing", "python_import")


def test_a_log_stored_before_the_chain_was_collected_is_read_from_its_excerpt(healthy):
    log = collector.parse_log(PROBE + COMMIT_FAILED)
    del log["failing_chain"]
    log["excerpt"] = PROBE + COMMIT_FAILED
    assert patterns.terminal(log)[0]["class"].endswith("CommitFailedException")
    assert set(patterns.find(log, patterns.terminal(log))) == {"commit_conflict"}
