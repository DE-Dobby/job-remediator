"""The airflow_task job type: an Airflow task that is not a Spark job, judged from its
task log, and failures grouped by the resource they point at.

tests/fixtures/task_logs/plain/*.log are hand-written task logs in Airflow 3's
JSON-lines form. Every host, path and name in them is made up; the exception texts are
the ones Python, requests and the Airflow task SDK print.
"""
import datetime
import json
import pathlib
import shutil

import pytest

from remediator import cli, config, core, jobtypes, rules
from remediator.jobtypes import airflow_task, tasklog

LOGS = pathlib.Path(__file__).parent / "fixtures" / "task_logs" / "plain"
JT = airflow_task.JOB_TYPE
# fixture -> (error_code, failure_mode, the rule's action, resource key)
CASES = {
    "permission_denied": ("permission_denied", "file", "escalate",
                          "path:/opt/demo-secrets/rpc_credentials"),
    "connection_refused": ("service_unreachable", "connection_refused", "retry_after",
                           "endpoint:10.0.0.5:9100"),
    "api_refused": ("scheduler_api_unreachable", "connection_refused", "retry_after",
                    "endpoint:127.0.0.1:8080"),
    "api_timed_out": ("scheduler_api_unreachable", "timed_out", "retry_after",
                      "endpoint:127.0.0.1:8080"),
    "api_read_timeout": ("http_read_timeout", "scheduler_api", "retry_after",
                         "service:scheduler_api"),
    "http_read_timeout": ("http_read_timeout", "http", "retry_after", "endpoint:10.0.0.7:8443"),
    "unknown_health": ("unknown", None, "escalate", None),
}


@pytest.fixture
def logdir(tmp_path, monkeypatch):
    """An Airflow log directory, and a function that puts a fixture in it as an attempt.
    `hour` moves the log's timestamps, so runs can be spread over time."""
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))

    def put(fixture, task="check", attempt=1, dag="demo_check", hour=0):
        run = f"scheduled__2026-01-01T{hour:02d}:00:00+00:00"
        name = f"dag_id={dag}/run_id={run}/task_id={task}/attempt={attempt}.log"
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        text = (LOGS / f"{fixture}.log").read_text()
        (tmp_path / name).write_text(text.replace("2026-01-01T00:", f"2026-01-01T{hour:02d}:"))
        return name
    return put


def _run(name):
    i = tasklog.parse_path(name)
    return core.RunIdentity(i["task_id"], i["run_id"], i["attempt"], job_type="airflow_task",
                            scheduler="airflow:test", workflow_id=i["dag_id"],
                            task_id=i["task_id"])


# ---------------------------------------------------------------- collecting

def test_the_job_type_is_registered():
    assert jobtypes.get("airflow_task") is JT and JT.name == "airflow_task"


def test_collect_keeps_the_exception_chain_and_no_spark(logdir):
    ev = JT.collect(logdir("connection_refused"))
    assert ev["state"] == "FAILED" and ev["duration_s"] == 2.5
    assert ev["task"]["exceptions"] == [
        {"class": "ConnectionRefusedError", "message": "[Errno 111] Connection refused"},
        {"class": "DemoWatchError",
         "message": "status check failed (http://10.0.0.5:9100/status): URLError: "
                    "<urlopen error [Errno 111] Connection refused>"}]
    assert (ev["task"]["exception"], ev["task"]["try_number"]) == ("DemoWatchError", 1)
    assert ev["resource"] == {"kind": "endpoint", "value": "10.0.0.5:9100",
                              "key": "endpoint:10.0.0.5:9100"}
    assert not {"log", "history", "executors"} & set(ev)
    assert JT.usage(ev) == (2.5, None) and JT.current_value("executor.memory", ev["config"]) is None


def test_last_error_lines_and_exit_code_are_kept_scrubbed(logdir):
    ev = JT.collect(logdir("unknown_health"))
    assert ev["task"]["exit_code"] == 2
    assert ev["task"]["error_lines"] == ["Command exited with return code 2",
                                         "Task failed with exception"]
    kept = json.dumps(ev)
    assert "abc123" not in kept and "demo-bucket" not in kept
    assert "token=<removed> s3://<path>" in ev["task"]["message"]


def test_a_task_that_never_ran_has_the_runners_error(logdir):
    task = JT.collect(logdir("api_timed_out"))["task"]
    assert (task["not_started"], task["runner_error"], task["exceptions"]) == (True, "timed out", [])
    assert task["server"] == "http://127.0.0.1:8080/execution/"
    assert len(task["error_lines"]) == 2


def test_only_failed_attempts_are_failed_units(logdir):
    logdir("not_failed", task="ok")
    name = logdir("permission_denied")
    assert JT.failed_units() == [name] and JT.find(_run(name)) == name
    assert JT.collect(logdir("not_failed", task="ok"))["state"] == "UNKNOWN"


def test_resources_are_normalized():
    assert tasklog.endpoint("see https://u:pw@api.example.com/v1/x now") == "api.example.com:443"
    assert tasklog.endpoint("HTTPConnectionPool(host='h.example', port=81): x") == "h.example:81"
    assert tasklog.endpoint("nothing here") is None
    assert tasklog.quoted_path("denied: '/a//b/../c/'") == "/a/b/../c"
    assert tasklog.resource("path", None) is None


# ---------------------------------------------------------------- classifying

@pytest.mark.parametrize("fixture", CASES)
def test_plain_task_failures_are_classified(logdir, ruleset, fixture):
    code, mode, action, key = CASES[fixture]
    ev = JT.collect(logdir(fixture))
    cls = JT.classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == (code, mode)
    assert cls["error_text"] and cls["evidence"]
    assert (ev["resource"] or {}).get("key") == key
    sug = rules.choose(code, *ruleset(code), ev["config"], mode, JT.current_value)
    assert sug["action"] == action


def test_signals_come_from_a_fixed_vocabulary(logdir):
    keys = lambda f: [s[0] for s in JT.signals(JT.collect(logdir(f)), {})]
    assert keys("permission_denied") == ["resource.kind=path", "task.errno=13",
                                         "task.exception=PermissionError"]
    assert keys("connection_refused") == ["resource.kind=endpoint", "task.errno=111",
                                          "task.exception=ConnectionRefusedError"]
    assert keys("api_refused") == ["resource.kind=endpoint", "task.errno=111", "task.not_started"]
    assert keys("unknown_health") == ["task.exception=RuntimeError", "task.exit_code=2"]


# ---------------------------------------------------------------- deciding and grouping

@pytest.fixture
def recorded(world, monkeypatch, logdir):
    """core on the in-memory ledger with the real airflow_task job type."""
    monkeypatch.setattr(jobtypes, "get", lambda name: JT)
    return world["ledger"]


def _observe(name):
    core.observe(_run(name), log=lambda m: None)


def test_a_refused_file_is_not_retried_and_repeats_are_one_incident(recorded, logdir):
    """The same unreadable file failing two tasks every hour: one thing to look at."""
    for hour in range(4):
        _observe(logdir("permission_denied", hour=hour))
        _observe(logdir("permission_denied", task="other_check", hour=hour))
    assert {d["action"] for d in recorded.decisions} == {"escalate"}
    [inc] = recorded.incidents
    assert inc["members"] == set(range(1, 9)) and inc["error_code"] == "permission_denied"
    assert inc["resource_key"] == "path:/opt/demo-secrets/rpc_credentials"


def test_only_the_first_failure_of_a_resource_alerts(world, monkeypatch, logdir):
    monkeypatch.setattr(jobtypes, "get", lambda name: JT)
    alerts = [core.judge(_run(logdir("permission_denied", hour=h)), log=lambda m: None,
                         jev_client=None).alert for h in range(3)]
    assert alerts == [True, False, False]


def test_another_resource_or_error_type_is_another_group(recorded, logdir):
    _observe(logdir("connection_refused", hour=0))
    _observe(logdir("permission_denied", hour=1))
    _observe(logdir("http_read_timeout", hour=2))
    _observe(logdir("unknown_health", hour=3))           # points at nothing
    assert recorded.incidents == []


def test_a_resource_quiet_for_longer_than_the_window_starts_over(recorded, logdir, monkeypatch):
    monkeypatch.setattr(config, "RESOURCE_WINDOW_S", 7200)
    for hour in (0, 1, 5, 6):
        _observe(logdir("connection_refused", hour=hour))
    assert [sorted(i["members"]) for i in recorded.incidents] == [[1, 2], [3, 4]]


def test_a_refused_service_is_waited_for_twice_then_left(recorded, logdir):
    for attempt in (1, 2, 3):
        _observe(logdir("connection_refused", attempt=attempt))
    assert [d["action"] for d in recorded.decisions] == ["retry_after", "retry_after", "escalate"]


def test_grouping_never_changes_the_decision(recorded, logdir):
    for hour in range(3):
        _observe(logdir("http_read_timeout", hour=hour))
    assert [d["action"] for d in recorded.decisions] == ["retry_after"] * 3
    assert len(recorded.incidents) == 1 and recorded.overrides == []


# ---------------------------------------------------------------- recurring across runs

def test_a_failure_recurring_every_run_is_escalated_past_the_cap(world, monkeypatch, logdir):
    """A service that stays down fails every scheduled run once. Each run alone is told
    to wait and re-run; seen across runs, the fourth is not."""
    monkeypatch.setattr(jobtypes, "get", lambda name: JT)
    got = [core.judge(_run(logdir("connection_refused", hour=h)), log=lambda m: None,
                      jev_client=None) for h in range(6)]
    assert [d.action for d in got] == ["retry_after"] * 3 + ["escalate"] * 3
    assert "recurring across runs: 3 earlier run(s)" in got[3].reason
    assert "endpoint:10.0.0.5:9100" in got[3].reason and got[5].reason.count("5 earlier")
    # The first failure alerts, the escalation alerts once, nothing else does.
    assert [d.alert for d in got] == [True, False, False, True, False, False]
    assert len({d.incident_id for d in got[1:]}) == 1


def test_recurrence_counts_runs_of_the_same_job_error_and_resource(recorded, logdir, monkeypatch):
    for h in range(3):
        _observe(logdir("connection_refused", hour=h))
    _observe(logdir("connection_refused", task="other_check", hour=3))     # another job
    _observe(logdir("http_read_timeout", hour=3))                          # another error
    assert [d["action"] for d in recorded.decisions][3:] == ["retry_after", "retry_after"]
    monkeypatch.setattr(config, "RECURRENCE_WINDOW_S", 7200)
    _observe(logdir("connection_refused", hour=4))                         # only 2 in the window
    assert recorded.decisions[-1]["action"] == "retry_after"
    monkeypatch.setattr(config, "RECURRENCE_WINDOW_S", 86400)
    _observe(logdir("connection_refused", hour=5))
    assert recorded.decisions[-1]["action"] == "escalate"


def test_attempts_of_one_run_are_one_recurrence(recorded, logdir):
    for attempt in (1, 2):
        _observe(logdir("connection_refused", attempt=attempt, hour=0))
    _observe(logdir("connection_refused", hour=1))
    _observe(logdir("connection_refused", hour=2))
    assert {d["action"] for d in recorded.decisions} == {"retry_after"}     # 2 earlier runs


def test_a_recurring_failure_that_names_no_resource_is_grouped_by_its_job(world, monkeypatch, logdir):
    """Nothing to key an incident by, so the job itself is the key: still one alert."""
    monkeypatch.setattr(jobtypes, "get", lambda name: JT)
    monkeypatch.setitem(CASES, "x", None)
    monkeypatch.setattr(airflow_task, "resource_of", lambda task: None)
    got = [core.judge(_run(logdir("http_read_timeout", hour=h)), log=lambda m: None,
                      jev_client=None) for h in range(5)]
    assert [d.action for d in got] == ["retry_after"] * 3 + ["escalate"] * 2
    assert [d.incident_id for d in got] == [None, None, None, 1, 1]
    assert [d.alert for d in got] == [True, True, True, True, False]
    assert world["ledger"].incidents[0]["resource_key"].startswith("job:")


def test_an_escalate_rule_is_not_called_recurring(recorded, logdir):
    for h in range(5):
        _observe(logdir("permission_denied", hour=h))
    assert all("recurring" not in d["reason"] for d in recorded.decisions)
