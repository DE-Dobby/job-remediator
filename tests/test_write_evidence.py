"""Did a failed attempt reach its write? Read from what the History Server keeps of the
attempt (collector.write_evidence) and turned into a verdict by the Spark job type.

The REST answers here are hand-written in the shape of Spark 4.1's `/sql`, `/jobs` and
`/stages`; docs/rerun-safety.md says which cases were also seen on a cluster.
"""
import pytest

from remediator import config, kube
from remediator.jobtypes.spark import JOB_TYPE as SPARK
from remediator.jobtypes.spark import collector
from remediator.jobtypes.spark.collector import write_evidence
from tests.kubefake import FakeKube

APP = {"id": "spark-1", "attempts": [{"completed": True}]}
READ = ["AdaptiveSparkPlan", "HashAggregate", "Exchange", "Scan parquet "]
APPEND = ["AppendData", "AdaptiveSparkPlan", "Exchange", "MapInPandas", "BatchScan lake.db.src"]
V1 = ["Execute InsertIntoHadoopFsRelationCommand", "WriteFiles", "Exchange", "Scan parquet "]


def plan(mode):
    return ("== Physical Plan ==\nExecute InsertIntoHadoopFsRelationCommand (5)\n+- WriteFiles (4)\n"
            "\n\n(4) WriteFiles\nInput [2]: [id#0L, v#1]\n\n"
            "(5) Execute InsertIntoHadoopFsRelationCommand\nInput [2]: [id#0L, v#1]\n"
            f"Arguments: s3a://lake/out, false, Parquet, [path=s3a://lake/out], {mode}, [id, v]\n")


def query(i, nodes, status="FAILED", failed=(), ok=(), description=None):
    return {"id": i, "status": status, "nodes": [{"nodeId": n, "nodeName": name}
                                                 for n, name in enumerate(nodes)],
            "planDescription": description or "", "successJobIds": list(ok),
            "failedJobIds": list(failed), "runningJobIds": []}


def job(i, stages, description="save at NativeMethodAccessorImpl.java:0"):
    return {"jobId": i, "stageIds": list(stages), "description": description}


def stage(i, status="COMPLETE", done=4, failed=0, shuffle=1000, name="save at X.java:0", **more):
    return {"stageId": i, "attemptId": 0, "status": status, "name": name,
            "numCompleteTasks": done, "numFailedTasks": failed, "numActiveTasks": 0,
            "numKilledTasks": 0, "shuffleWriteBytes": shuffle,
            "shuffleWriteRecords": shuffle // 10, "outputBytes": 0, "outputRecords": 0,
            "firstTaskLaunchedTime": "2026-12-14T01:00:00.000GMT" if done or failed else None,
            **more}


def state(executions, jobs=(), stages=(), log="", app=APP):
    w = write_evidence(app, list(executions), list(jobs), list(stages), log)
    return w["state"], w["code"]


# ---------------------------------------------------------------- no write

def test_a_job_that_only_read_wrote_nothing():
    w = write_evidence(APP, [query(0, READ, "COMPLETED", ok=[0]), query(1, READ, failed=[1])],
                       [job(0, [0]), job(1, [1])], [stage(0), stage(1, "FAILED", 0, 4, 0)], "")
    assert w == {"state": "none", "code": "no_write_query", "queries": 2, "write_queries": 0}


def test_a_job_that_failed_before_any_query_wrote_nothing():
    assert state([]) == ("none", "no_write_query")


def test_a_write_that_failed_in_the_stage_before_its_write_stage_wrote_nothing():
    """Adaptive execution: the shuffle stage is its own job. Some of its tasks finished
    and wrote shuffle output, then it failed; the write job was never submitted."""
    assert state([query(0, APPEND, failed=[0])], [job(0, [0])],
                 [stage(0, "FAILED", done=2, failed=4)]) == ("none", "write_stage_not_started")


def test_without_adaptive_execution_the_write_stage_is_the_one_that_never_started():
    stages = [stage(0, "FAILED", 0, 4, 0), stage(1, "PENDING", 0, 0, 0)]
    assert state([query(0, APPEND, failed=[0])], [job(0, [0, 1])], stages) == (
        "none", "write_stage_not_started")


def test_a_write_that_failed_while_planning_ran_nothing():
    assert state([query(0, APPEND)]) == ("none", "write_stage_not_started")


def test_a_stage_that_was_retried_is_read_over_all_its_attempts():
    stages = [stage(0, "FAILED", 0, 4, 0), {**stage(0, "FAILED", 1, 3, 500), "attemptId": 1}]
    assert state([query(0, APPEND, failed=[0])], [job(0, [0])], stages)[0] == "none"


AQE = "$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768"


def test_a_stage_adaptive_execution_submitted_is_not_the_write_stage():
    """Seen on the cluster: every task of the shuffle stage died (an OOM in the scan), so
    it wrote no shuffle output; and a broadcast was collected, then the driver died."""
    assert state([query(0, APPEND, failed=[0])], [job(0, [0])],
                 [stage(0, "FAILED", 0, 5, 0, name=AQE)]) == ("none", "write_stage_not_started")
    assert state([query(0, APPEND, ok=[2])], [job(2, [2])],
                 [stage(2, shuffle=0, name=AQE)]) == ("none", "write_stage_not_started")


def test_the_stage_after_it_is_the_write_stage():
    jobs = [job(0, [0]), job(1, [1, 2])]
    stages = [stage(0, name=AQE), stage(1, "SKIPPED", 0, 0, 0, name=AQE),
              stage(2, "FAILED", 0, 4, 0)]
    assert state([query(0, APPEND, ok=[0], failed=[1])], jobs, stages) == (
        "started", "write_stage_started")


@pytest.mark.parametrize("mode", ["Append", "ErrorIfExists"])
def test_a_file_write_that_does_not_overwrite_is_read_like_a_table_write(mode):
    assert state([query(0, V1, failed=[0], description=plan(mode))], [job(0, [0])],
                 [stage(0, "FAILED", 2, 4)]) == ("none", "write_stage_not_started")


@pytest.mark.parametrize("nodes", [
    ["Execute CreateViewCommand"], ["Execute SetCommand"],
    ["AppendColumns", "MapGroups", "Scan parquet "],
    ["BatchScan lake.db.updates", "Scan parquet spark_catalog.default.create_log"]])
def test_commands_and_nodes_that_change_nothing_are_not_writes(nodes):
    assert state([query(0, nodes, "COMPLETED")]) == ("none", "no_write_query")


# ---------------------------------------------------------------- a write that started

def test_a_write_stage_that_launched_a_task_may_have_written():
    """No shuffle before the write: the stage that failed is the one that writes."""
    assert state([query(0, APPEND, failed=[0])], [job(0, [0])],
                 [stage(0, "FAILED", 0, 4, 0)]) == ("started", "write_stage_started")


def test_a_failed_stage_with_no_shuffle_output_is_taken_as_the_write_stage():
    """A shuffle stage none of whose tasks finished looks the same: not re-run."""
    assert state([query(0, APPEND, failed=[0])], [job(0, [0])],
                 [stage(0, "FAILED", 0, 8, 0)])[0] == "started"


def test_a_write_that_failed_in_its_commit_had_written():
    jobs, stages = [job(0, [0]), job(1, [1, 2])], [stage(0), stage(1, "SKIPPED", 0, 0, 0),
                                                   stage(2, shuffle=0)]
    assert state([query(0, APPEND, ok=[0, 1])], jobs, stages) == ("started", "write_stage_started")


def test_an_overwriting_file_write_changes_the_target_before_any_stage():
    assert state([query(0, V1, failed=[0], description=plan("Overwrite"))], [job(0, [0])],
                 [stage(0, "FAILED", 2, 4)]) == ("started", "command_ran")


def test_a_file_write_whose_mode_cannot_be_read_is_taken_as_overwriting():
    assert state([query(0, V1, failed=[0])], [job(0, [0])],
                 [stage(0, "FAILED", 2, 4)]) == ("started", "command_ran")


@pytest.mark.parametrize("nodes", [
    ["Execute SaveIntoDataSourceCommand"], ["Execute DropTableCommand"], ["DeleteFromTable"],
    ["AtomicReplaceTableAsSelect", "Scan parquet "], ["Call"], ["AppendDataExecV1"],
    ["Execute SomeCommandNobodyKnows"]])
def test_any_other_command_counts_from_the_moment_it_starts(nodes):
    assert state([query(0, nodes)]) == ("started", "command_ran")


def test_an_action_that_writes_by_itself_is_seen_by_its_stage_name():
    for name in ("foreachPartition at /opt/jobs/load.py:41", "saveAsTextFile at X.java:0",
                 "runJob at SparkHadoopWriter.scala:83"):
        assert state([], [job(0, [0])], [stage(0, name=name)]) == ("started", "side_effect_stage")


def test_a_stage_that_recorded_output_wrote():
    assert state([], [job(0, [0])], [stage(0, outputBytes=4096)]) == ("started", "output_recorded")


def test_a_commit_the_log_shows_started_counts_without_a_query():
    log = "26/12/14 INFO SparkWrite: Committing append with 4 new data files to table lake.db.t"
    assert state([], log=log) == ("started", "commit_started")


# ---------------------------------------------------------------- a write that finished

def test_an_earlier_write_that_completed_decides():
    executions = [query(0, APPEND, "COMPLETED", ok=[0]), query(1, READ, failed=[1])]
    assert state(executions, [job(0, [0]), job(1, [1])],
                 [stage(0, shuffle=0), stage(1, "FAILED", 0, 4, 0)]) == ("finished", "write_completed")


def test_a_command_that_completed_wrote():
    assert state([query(0, ["DropTable"], "COMPLETED")]) == ("finished", "write_completed")
    assert state([query(0, ["CreateTableAsSelect"], "COMPLETED")]) == (
        "finished", "write_completed")


@pytest.mark.parametrize("nodes", [["CreateNamespace"], ["CreateTable"],
                                   ["Execute CreateDataSourceTableCommand"],
                                   ["Execute CreateDatabaseCommand"]])
def test_creating_a_namespace_or_an_empty_table_writes_no_rows(nodes):
    """The commit-conflict writers start with CREATE NAMESPACE / TABLE IF NOT EXISTS; on
    the cluster a writer that lost its first commit was taken as having written."""
    executions = [query(0, nodes, "COMPLETED"), query(1, APPEND)]
    assert state(executions) == ("none", "write_stage_not_started")


def test_a_commit_the_log_shows_finished_decides_even_without_the_history_server():
    log = "26/12/14 INFO SnapshotProducer: Committed snapshot 4127 (MergeAppend)"
    assert state([query(0, READ, "COMPLETED")], log=log) == ("finished", "commit_logged")
    assert write_evidence(None, None, None, None, log)["code"] == "commit_logged"


# ---------------------------------------------------------------- nothing to go by

def test_no_history_server_is_no_evidence():
    assert write_evidence(None, None, None, None, "") == {
        "state": "unknown", "code": "no_history", "queries": None, "write_queries": None}
    assert write_evidence(APP, None, [], [], "")["code"] == "no_history"     # too many queries
    assert write_evidence(APP, [], None, [], "")["code"] == "no_history"


def test_an_event_log_that_was_never_closed_is_not_trusted_to_be_whole():
    """The driver was killed: its last events may be missing."""
    assert state([query(0, READ, failed=[0])], [job(0, [0])], [stage(0, "FAILED", 0, 4, 0)],
                 app={"attempts": [{"completed": False}]}) == ("unknown", "event_log_incomplete")


def test_a_write_seen_in_an_unfinished_event_log_still_counts():
    assert state([query(0, APPEND, "COMPLETED")], app={"attempts": [{"completed": False}]}) == (
        "finished", "write_completed")


def test_queries_the_history_server_dropped_make_the_list_unusable():
    assert state([query(7, READ, "COMPLETED"), query(8, READ)]) == ("unknown", "executions_missing")


def test_a_job_or_stage_that_is_not_on_record_is_no_evidence():
    assert state([query(0, APPEND, failed=[3])]) == ("unknown", "jobs_missing")
    assert state([query(0, APPEND, failed=[3])], [job(3, [9])]) == ("unknown", "jobs_missing")


def test_every_code_has_its_sentence():
    codes = {"no_write_query", "write_stage_not_started", "write_completed", "commit_logged",
             "command_ran", "write_stage_started", "side_effect_stage", "output_recorded",
             "commit_started", "no_history", "event_log_incomplete", "executions_missing",
             "jobs_missing"}
    assert set(collector.WRITE_WHY) == codes


# ---------------------------------------------------------------- reading it

def test_the_history_server_is_asked_for_every_query_and_waited_for(monkeypatch):
    answers = iter([{"attempts": [{"completed": False}]}, APP])
    asked, slept = [], []

    def history(path):
        asked.append(path)
        if path == "applications/spark-1":
            return next(answers)
        if "/sql?" in path:
            first = "offset=0&" in path
            return [query(i, READ, "COMPLETED") for i in range(200 if first else 3)]
        return []
    monkeypatch.setattr(collector, "history", history)
    monkeypatch.setattr(collector.time, "sleep", slept.append)
    w = collector.write_signals("spark-1", "", wait_s=30)
    assert w["queries"] == 203 and len(slept) == 1 and asked.count("applications/spark-1") == 2
    assert [p for p in asked if "/sql?" in p] == [
        "applications/spark-1/sql?details=true&planDescription=true&offset=0&length=200",
        "applications/spark-1/sql?details=true&planDescription=true&offset=200&length=200"]


def test_more_queries_than_are_read_is_no_evidence(monkeypatch):
    monkeypatch.setattr(collector, "SQL_MAX_PAGES", 2)
    monkeypatch.setattr(collector, "history", lambda path: APP if path.endswith("spark-1") else (
        [query(0, READ)] * 200 if "/sql?" in path else []))
    assert collector.write_signals("spark-1", "", wait_s=0)["code"] == "no_history"


def test_an_application_that_never_completes_is_waited_for_only_so_long(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(collector.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(collector.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    monkeypatch.setattr(collector, "history", lambda path: (
        {"attempts": [{"completed": False}]} if path.endswith("spark-1") else []))
    assert collector.write_signals("spark-1", "", wait_s=7)["code"] == "event_log_incomplete"
    assert clock[0] == 7.0


# ---------------------------------------------------------------- the job type's verdict

def ended(evidence, writes):
    ev = evidence("udf_oom_killed")
    if writes is not None:
        ev["writes"] = writes
    return ev


@pytest.mark.parametrize("writes, verdict, code", [
    ({"state": "none", "code": "write_stage_not_started"}, "none", "write_stage_not_started"),
    ({"state": "none", "code": "no_write_query"}, "none", "no_write_query"),
    ({"state": "started", "code": "write_stage_started"}, "maybe", "write_stage_started"),
    ({"state": "finished", "code": "write_completed"}, "some", "write_completed"),
    ({"state": "unknown", "code": "event_log_incomplete"}, "maybe", "event_log_incomplete"),
    (None, "maybe", "no_evidence"),                    # collected before this was read
    ({"state": "none", "code": "something_new"}, "maybe", "no_evidence"),
    ({"state": "none"}, "maybe", "no_evidence"),
])
def test_the_verdict_of_a_job_that_ran(evidence, writes, verdict, code):
    w = SPARK.written(ended(evidence, writes), {})
    assert (w["verdict"], w["code"]) == (verdict, code) and w["why"]
    assert (SPARK.nothing_written(ended(evidence, writes), {}) is not None) == (verdict == "none")


def test_a_job_that_was_still_running_may_write_after_it_was_read(evidence):
    ev = evidence("hang_stuck_stage")
    ev["writes"] = {"state": "none", "code": "no_write_query"}     # even if it said so
    assert SPARK.written(ev, {})["code"] == "still_running"
    assert SPARK.nothing_written(ev, {}) is None


def test_a_driver_that_never_started_needs_no_history(evidence):
    w = SPARK.written(evidence("image_pull_backoff"), {})
    assert (w["verdict"], w["code"], w["why"]) == ("none", "not_started",
                                                  "the driver pod never started")


@pytest.mark.parametrize("setting", ["off", "of", ""])
def test_the_owner_can_turn_the_reading_off(evidence, monkeypatch, setting):
    """For jobs that write outside Spark: then only a job that never started is cleared."""
    monkeypatch.setattr(config, "WRITE_EVIDENCE", setting)
    w = SPARK.written(ended(evidence, {"state": "none", "code": "no_write_query"}), {})
    assert (w["verdict"], w["code"]) == ("maybe", "evidence_off")
    assert SPARK.written(evidence("image_pull_backoff"), {})["verdict"] == "none"


@pytest.mark.parametrize("state, read", [("FAILED", True), ("COMPLETED", False)])
def test_only_a_job_that_did_not_complete_is_read(monkeypatch, state, read):
    fake = FakeKube()
    fake.app("spark", "a", state=state)["status"]["sparkApplicationId"] = "spark-1"
    monkeypatch.setattr(kube, "client", lambda: fake)
    monkeypatch.setattr(config, "NAMESPACES", ("spark",))
    monkeypatch.setattr(collector, "history", lambda path: APP if path.endswith("spark-1") else [])
    ev = collector.collect("a")
    assert ("writes" in ev) == read
    if read:
        assert ev["writes"]["code"] == "no_write_query"


@pytest.mark.parametrize("field,value", [
    ("id", "spark-2"), ("id", None), ("attempts", [{"completed": "false"}]),
    ("sql", {}), ("jobs", {}), ("stages", {}),
])
def test_verified_prewrite_requires_matching_complete_history(monkeypatch, field, value):
    app = dict(APP)
    responses = {"sql": [], "jobs": [], "stages": []}
    (responses if field in responses else app)[field] = value

    def history(path):
        if path == "applications/spark-1":
            return app
        return responses[path.split("/")[-1].split("?")[0]]

    monkeypatch.setattr(collector, "history", history)
    assert collector.write_signals("spark-1", "", wait_s=0, early=True)["state"] == "unknown"


def test_early_completion_backoff(monkeypatch):
    clock = [0.0]
    delays = []

    def sleep(delay):
        delays.append(delay)
        clock[0] += delay

    monkeypatch.setattr(collector.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(collector.time, "sleep", sleep)
    monkeypatch.setattr(collector, "history", lambda path: (
        {"attempts": [{"completed": False}]} if path.endswith("spark-1") else []))
    assert collector.write_signals("spark-1", "", wait_s=7, early=True)["code"] == "event_log_incomplete"
    assert delays == [0.25, 0.5, 1, 2, 3, 0.25]
