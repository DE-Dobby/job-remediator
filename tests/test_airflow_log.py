"""The airflow_log collector: Spark run by spark-submit inside an Airflow task, read
from the task log alone, and core.observe(), which records a decision and applies none.

tests/fixtures/task_logs/*.log are hand-written task logs in Airflow 3's JSON-lines
form. Every table, bucket and path in them is made up. guard_candidate_cap and
api_unreachable follow the shape of failures read in production logs; submit_rc3 and
submit_rc2_commit were not seen there and are written from the job's exit codes.
"""
import json
import pathlib
import shutil

import pytest

from remediator import cli, config, core, jobtypes, kube, rules
from remediator.errors import JobNotFound
from remediator.jobtypes import spark
from remediator.jobtypes.spark import airflow_log, classifier, signals
from tests.kubefake import FakeKube

LOGS = pathlib.Path(__file__).parent / "fixtures" / "task_logs"
RUN = "scheduled__2026-01-01T00:00:00+00:00"
# fixture -> (error_code, failure_mode, the rule's action)
CASES = {
    "guard_candidate_cap": ("maintenance_guard", "candidate_cap", "escalate"),
    "api_unreachable": ("scheduler_api_unreachable", "execution_api", "retry_after"),
    "submit_rc3": ("ingest_protection", "submit_rc3", "retry_after"),
    "submit_rc2_commit": ("commit_conflict", "commit_failed", "retry_after"),
}


@pytest.fixture
def logdir(tmp_path, monkeypatch):
    """An Airflow log directory, and a function that puts a fixture in it as an attempt."""
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))

    def put(fixture, task="orphans", attempt=1, dag="demo_maintain", run=RUN):
        name = f"dag_id={dag}/run_id={run}/task_id={task}/attempt={attempt}.log"
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(LOGS / f"{fixture}.log", tmp_path / name)
        return name
    return put


def _run(task="orphans", attempt=1):
    return core.RunIdentity(task, RUN, attempt, scheduler="airflow:test",
                            workflow_id="demo_maintain", task_id=task)


# ---------------------------------------------------------------- collecting

def test_the_unit_is_the_attempts_log_path(logdir):
    name = logdir("guard_candidate_cap")
    assert airflow_log.unit_name(_run()) == name == spark.JOB_TYPE.find(_run())
    assert spark.JOB_TYPE.unit_name(_run()) == name
    assert spark.JOB_TYPE.find(_run(attempt=2)) is None
    assert airflow_log.parse_path(name) == {
        "dag_id": "demo_maintain", "run_id": RUN, "task_id": "orphans", "map_index": -1,
        "attempt": 1}
    mapped = core.RunIdentity("t", RUN, 2, workflow_id="d", task_id="t", map_index=3)
    assert airflow_log.unit_name(mapped).endswith("task_id=t/map_index=3/attempt=2.log")


def test_collect_reads_the_task_and_leaves_the_rest_empty(logdir):
    ev = spark.JOB_TYPE.collect(logdir("guard_candidate_cap"))
    assert ev["state"] == "FAILED" and ev["duration_s"] == 181.3
    assert ev["unit"] == {"cluster": config.SCHEDULER, "namespace": "demo_maintain",
                          "uid": ev["app_name"]}
    assert ev["task"] == {
        "failed": True, "exception": "MaintenanceError",
        "message": "cat.demo_db.state: 고아 후보 1203개 > 1000 -> 수동 확인 필요",
        "not_started": False, "server": None,
        "submits": [{"name": "orphan-dry", "rc": 0, "seconds": 121}],
        "rc": None, "spark_lines": 6, "cut_lines": 0}
    assert (ev["executors"], ev["driver"], ev["oom_killed"], ev["jvm_oom_exit"]) == ([], None, [], [])
    assert ev["history"]["failed_stages"] == [] and ev["config"]["conf"] == {}
    assert spark.JOB_TYPE.usage(ev) == (181.3, None)


def test_storage_paths_and_result_rows_are_not_kept(logdir):
    """The evidence is stored whole, so what must not be stored is cut while collecting."""
    kept = json.dumps(spark.JOB_TYPE.collect(logdir("guard_candidate_cap")), ensure_ascii=False)
    assert "s3://" not in kept.replace("s3://<path>", "") and "demo-bucket" not in kept
    assert "orphan_file_location" not in kept
    assert airflow_log.scrub("x rows=[{'a': 1}] s3a://b/k?X-Amz=1 fs.s3a.secret.key=abc "
                             "http://u:pw@h/p") == "x rows=[<removed>]"
    assert airflow_log.scrub("at s3a://b/k, fs.s3a.secret.key=abc http://u:pw@h/p") == (
        "at s3://<path>, fs.s3a.secret.key=<removed> http://<removed>@h/p")


def test_a_log_without_a_failure_record_is_not_called_failed(logdir):
    ev = airflow_log.collect(logdir("succeeded", task="verify"))
    assert ev["state"] == "UNKNOWN" and ev["failed_at"] is None
    logdir("guard_candidate_cap")
    assert airflow_log.failed_units() == [airflow_log.unit_name(_run())]


def test_only_logs_under_the_log_directory_are_read(logdir, tmp_path):
    with pytest.raises(JobNotFound):
        airflow_log.collect("dag_id=x/run_id=y/task_id=z/attempt=1.log")
    outside = tmp_path.parent / "outside.log"
    outside.write_text("{}\n")
    with pytest.raises(JobNotFound):
        airflow_log.collect("../outside.log")


def test_the_collector_is_chosen_by_config(monkeypatch, logdir):
    assert spark.source() is airflow_log
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    assert spark.source() is spark.collector
    fake = FakeKube()
    fake.app("spark", "j-1"), fake.app("spark", "j-2", state="COMPLETED")
    monkeypatch.setattr(kube, "client", lambda: fake)
    monkeypatch.setattr(config, "NAMESPACES", ("spark",))
    assert spark.JOB_TYPE.failed_units() == ["j-1"]
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "history_only")
    with pytest.raises(ValueError, match="kubernetes, airflow_log"):
        spark.source()
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", "")
    with pytest.raises(RuntimeError, match="REMEDIATOR_AIRFLOW_LOG_DIR"):
        airflow_log.failed_units()


# ---------------------------------------------------------------- classifying

@pytest.mark.parametrize("fixture", CASES)
def test_task_log_failures_are_classified(logdir, ruleset, fixture):
    code, mode, action = CASES[fixture]
    ev = airflow_log.collect(logdir(fixture))
    cls = classifier.classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == (code, mode)
    assert cls["error_text"] and cls["evidence"]
    sug = rules.choose(code, *ruleset(code), ev["config"], mode, classifier.current_value)
    assert sug["action"] == action


def test_the_guard_needs_every_submit_to_have_succeeded(logdir):
    """The same message after a failed spark-submit is not the guard speaking."""
    ev = airflow_log.collect(logdir("guard_candidate_cap"))
    ev["task"]["rc"] = 2
    cls = classifier.classify(ev)
    assert cls["error_code"] == "unknown" and "spark-submit exited rc=2" in cls["evidence"]


def test_error_content_is_the_drivers_when_it_shows_one(logdir):
    cls = classifier.classify(airflow_log.collect(logdir("submit_rc2_commit")))
    assert cls["error_class"].endswith("CommitFailedException")
    cls = classifier.classify(airflow_log.collect(logdir("guard_candidate_cap")))
    assert cls["error_class"] == "MaintenanceError"


def test_task_signals_come_from_a_fixed_vocabulary(logdir):
    keys = lambda f: [s[0] for s in signals.extract(airflow_log.collect(logdir(f)))]
    assert keys("guard_candidate_cap") == ["submit.exit_code=0", "task.guard=candidate_cap"]
    assert keys("api_unreachable") == ["task.not_started"]
    assert keys("submit_rc3") == ["submit.exit_code=3"]
    assert keys("submit_rc2_commit") == ["exception=CommitFailedException", "submit.exit_code=2"]


# ---------------------------------------------------------------- recording only

@pytest.fixture
def recorded(world, monkeypatch, logdir):
    """core on the in-memory ledger with the real Spark job type reading task logs."""
    monkeypatch.setattr(jobtypes, "get", lambda name: spark.JOB_TYPE)
    return world["ledger"]


def test_observe_stores_the_decision_and_returns_nothing(recorded, logdir):
    logdir("guard_candidate_cap", attempt=1)
    logdir("guard_candidate_cap", attempt=2)
    assert core.observe(_run(attempt=1), log=lambda m: None) is None
    assert core.observe(_run(attempt=2), log=lambda m: None) is None
    assert [(d["action"], d["mode"], d["error_code"]) for d in recorded.decisions] == [
        ("escalate", "observe", "maintenance_guard")] * 2
    assert recorded.overrides == []


def test_observe_writes_no_override_for_an_adjust(recorded, monkeypatch, evidence):
    """What judge() would apply, observe() only records."""
    ev = evidence("skew_agg")
    ev.update(app_name="u-1", run_id="u-1", state="FAILED")
    monkeypatch.setattr(spark.JOB_TYPE, "find", lambda run, strict=False: "u-1", raising=False)
    monkeypatch.setattr(spark.JOB_TYPE, "collect", lambda name, signal=None, strict=False: ev, raising=False)
    monkeypatch.setattr(spark.JOB_TYPE, "store_details", lambda *a: None, raising=False)
    core.observe(core.RunIdentity("skew_agg", "r1", 1, scheduler="test"), log=lambda m: None)
    [d] = recorded.decisions
    assert (d["action"], d["mode"]) == ("adjust", "observe") and recorded.overrides == []
    assert core.overrides_for(core.RunIdentity("skew_agg", "r1", 2, scheduler="test"),
                              log=lambda m: None) == {}


def test_a_second_unreachable_attempt_is_not_waited_for_again(recorded, logdir):
    logdir("api_unreachable", task="preflight", attempt=1)
    logdir("api_unreachable", task="preflight", attempt=2)
    for n in (1, 2):
        core.observe(_run("preflight", n), log=lambda m: None)
    assert [d["action"] for d in recorded.decisions] == ["retry_after", "escalate"]


def test_observe_needs_the_task_log_collector(monkeypatch):
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    with pytest.raises(SystemExit, match="airflow_log"):
        cli.observe(spark.JOB_TYPE, None, "airflow:test")
