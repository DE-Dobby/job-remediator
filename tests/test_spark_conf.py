"""What a spark-submit ran with, found where it was written down (remediator/spark_conf.py):
the command a BashOperator logged, spark-defaults.conf, a Standalone master's web UI, an
event log. And what that makes possible: a memory adjustment for a task that does not use
the wrapper, applied to the next attempt through `remediator spark-args`.
"""
import http.server
import io
import json
import threading
import urllib.request

import pytest

from remediator import config, core, spark_conf, spark_submit
from remediator.jobtypes import spark, tasklog
from remediator.jobtypes.spark import airflow_log
from tests.conftest import REAL_URLOPEN
from tests.small_team import spark_logs as logs

RUN = logs.RUN


def _records(text):
    return tasklog.records(text)


# ---------------------------------------------------------------- the command line

def test_a_bash_operators_command_is_parsed():
    sub = spark_conf.logged_command(_records(logs.log(logs.OOM_EXECUTOR)))
    assert sub.option("--executor-memory") == "1g" and sub.option("--master") == "spark://spark-master:7077"
    assert sub.confs == {"spark.sql.shuffle.partitions": "200"}
    assert sub.resource == ["/opt/jobs/orders_etl.py", "--date", "2026-03-01"]


def test_a_command_a_python_task_printed_is_parsed():
    sub = spark_conf.parse_command("/opt/spark/bin/spark-submit --driver-memory 2g --conf a.b=c job.py")
    assert sub.option("--driver-memory") == "2g" and sub.confs == {"a.b": "c"}


@pytest.mark.parametrize("text", [
    "ssh etl@10.0.0.9 spark-submit --master yarn job.py",       # runs somewhere else
    "docker exec spark spark-submit --executor-memory 8g job.py",
    "echo hello",
])
def test_a_spark_submit_that_runs_elsewhere_is_not_ours(text):
    assert spark_conf.parse_command(text) is None


def test_a_value_with_an_unresolved_variable_is_dropped_not_guessed():
    sub = spark_conf.parse_command("spark-submit --conf x=$FOO --conf y=1 --executor-memory $MEM j.py")
    assert sub.confs == {"y": "1"} and sub.option("--executor-memory") is None


def test_the_command_is_cut_at_the_next_shell_operator():
    sub = spark_conf.parse_command("spark-submit --master local[2] job.py a b && echo done | tee x")
    assert sub.resource == ["job.py", "a", "b"]


# ---------------------------------------------------------------- the settings

def test_the_settings_come_from_the_command_and_spark_defaults(tmp_path, monkeypatch):
    (tmp_path / "spark-defaults.conf").write_text(
        "spark.executor.memory 4g\nspark.executor.cores 2\nspark.sql.adaptive.enabled true\n")
    monkeypatch.setenv("SPARK_CONF_DIR", str(tmp_path))
    monkeypatch.setenv("REMEDIATOR_SPARK_MASTER_UI", "off")
    found = spark_conf.discover(_records(logs.log(logs.OOM_EXECUTOR)))
    cfg = found["config"]
    assert cfg["executor_memory"] == "1g"          # the command beats spark-defaults.conf
    assert cfg["executor_cores"] == 2              # only spark-defaults.conf has it
    assert cfg["driver_memory"] == "1g" and cfg["master_kind"] == "standalone"
    assert cfg["conf"]["spark.sql.shuffle.partitions"] == "200"
    assert found["sources"]["spark.executor.cores"] == "spark-defaults.conf"
    assert found["sources"]["spark.executor.memory"] == "command line"


def test_a_task_with_no_command_and_no_source_has_nothing_to_discover(monkeypatch):
    monkeypatch.delenv("REMEDIATOR_SPARK_MASTER_UI", raising=False)
    assert spark_conf.discover(_records(logs.log(logs.OOM_EXECUTOR, command=None))) is None


def test_verbose_output_and_the_granted_line_are_read():
    out = ["INFO StandaloneAppClient$ClientEndpoint: Executor added: app-20260302010002-0003/0 on "
           "worker-1 (172.18.0.5:41234) with 2 core(s)",
           "INFO StandaloneSchedulerBackend: Granted executor ID app-20260302010002-0003/0 on "
           "hostPort 172.18.0.5:41234 with 2 core(s), 3.0 GiB RAM",
           "  (spark.executor.memory,3g)", "  (spark.sql.shuffle.partitions,64)"]
    facts = spark_conf.output_facts(_records(logs.log(out, command=None)))
    assert facts["executor_memory"] == "3072m" and facts["executor_cores"] == 2
    assert facts["props"] == {"spark.executor.memory": "3g", "spark.sql.shuffle.partitions": "64"}
    assert facts["app_id"] == "app-20260302010002-0003"


# ---------------------------------------------------------------- a master, an event log

class _Master(http.server.BaseHTTPRequestHandler):
    body = {}

    def do_GET(self):                                   # noqa: N802
        if self.path.rstrip("/") == "/json":
            data = json.dumps(self.body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_error(404)

    def log_message(self, *a):
        pass


@pytest.fixture
def master(monkeypatch):
    """A fake Standalone master web UI on localhost; its /json is `master.body`."""
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)     # localhost only
    srv = http.server.HTTPServer(("127.0.0.1", 0), _Master)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setenv("REMEDIATOR_SPARK_MASTER_UI", f"http://127.0.0.1:{srv.server_port}")

    class Master:
        @staticmethod
        def set(apps, workers=((2048, 2),)):
            start = int(logs.T0.timestamp() * 1000) + 3000
            _Master.body = {
                "workers": [{"memory": m, "cores": c, "state": "ALIVE"} for m, c in workers],
                "activeapps": [],
                "completedapps": [{"id": a[0], "name": a[1], "starttime": start + i, "cores": 2,
                                   "memoryperexecutor": a[2], "state": "FINISHED"}
                                  for i, a in enumerate(apps)]}
    yield Master
    srv.shutdown()


def test_the_master_says_what_memory_each_executor_got(master):
    master.set([("app-20260302010003-0001", "orders_etl", 2048)])
    cfg = spark_conf.discover(_records(logs.log(logs.OOM_EXECUTOR)))
    assert cfg["config"]["executor_memory"] == "2048m"       # asked 1g, but the master gave this
    assert cfg["sources"]["spark.executor.memory"] == "standalone master"
    assert cfg["app_id"] == "app-20260302010003-0001"
    assert cfg["config"]["max_worker_memory_mb"] == 2048


def test_two_candidate_applications_are_no_answer(master):
    master.set([("app-1", "orders_etl", 2048), ("app-2", "orders_etl", 4096)])
    cfg = spark_conf.discover(_records(logs.log(logs.OOM_EXECUTOR)))
    assert cfg["config"]["executor_memory"] == "1g" and cfg["app"] is None   # the command's


def test_a_master_that_does_not_answer_changes_nothing(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)
    monkeypatch.setenv("REMEDIATOR_SPARK_MASTER_UI", "http://127.0.0.1:9")
    assert spark_conf.discover(_records(logs.log(logs.OOM_EXECUTOR)))["config"]["executor_memory"] == "1g"


def test_an_event_log_holds_every_property_and_the_last_task(tmp_path, master):
    master.set([("app-20260302010003-0001", "orders_etl", 1024)])
    (tmp_path / "app-20260302010003-0001").write_text("\n".join(json.dumps(e) for e in [
        {"Event": "SparkListenerEnvironmentUpdate",
         "Spark Properties": {"spark.executor.memory": "1g", "spark.sql.shuffle.partitions": "200",
                              "spark.executor.memoryOverhead": "512m"}},
        {"Event": "SparkListenerTaskEnd", "Task Info": {"Finish Time": 1772413210000}},
        {"Event": "SparkListenerTaskEnd", "Task Info": {"Finish Time": 1772413260000}}]) + "\n")
    cfg = spark_conf.event_log(str(tmp_path), "app-20260302010003-0001")
    assert cfg["spark.executor.memoryOverhead"] == "512m"
    prog = spark_conf.event_log_progress(str(tmp_path), "app-20260302010003-0001")
    assert prog["tasks_ended"] == 2 and prog["last_task_at"].startswith("2026-03-02T")


# ---------------------------------------------------------------- a decision for a plain task

@pytest.fixture
def plain(world, tmp_path, monkeypatch):
    """The real Spark job type and rules on the in-memory ledger, reading task logs from a
    directory; `put` writes an attempt's log."""
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    monkeypatch.setenv("REMEDIATOR_SPARK_MASTER_UI", "off")
    monkeypatch.delenv("SPARK_CONF_DIR", raising=False)
    monkeypatch.delenv("SPARK_HOME", raising=False)

    def run(attempt=1):
        return core.RunIdentity("load", RUN, attempt, scheduler="airflow:test", job_type="spark",
                                workflow_id="orders", task_id="load")

    def put(text, attempt=1):
        name = tasklog.unit_name(run(attempt))
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)

    class Plain:
        pass
    p = Plain()
    p.run, p.put, p.world = run, put, world
    return p


def _declare_safe(world):
    world["ledger"].outputs = None


def test_an_executor_that_ran_out_of_memory_is_adjusted_from_the_logged_command(plain, monkeypatch):
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("heap",))
    monkeypatch.setattr(config, "SCHEDULER", "airflow:test")
    plain.put(logs.log(logs.OOM_EXECUTOR, command=logs.COMMAND.replace("--executor-memory 1g", "--executor-memory 4g")))
    d = core.judge(plain.run(1), log=lambda m: None, jev_client=None)
    assert (d.error_code, d.action) == ("heap", "adjust"), d.reason
    assert d.applied == {"executor.memory": "6g"}            # stepped from the 4g it ran with
    out, err = io.StringIO(), io.StringIO()
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "orders")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "load")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", RUN)
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "2")
    spark_submit.args_main(["--job", "load", "--master", "spark://spark-master:7077"], out, err)
    assert out.getvalue().split() == ["--executor-memory", "6g"]
    assert err.getvalue().startswith("remediator spark-args load: ")


def test_without_the_command_nothing_is_known_and_nothing_is_adjusted(plain, monkeypatch):
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("heap",))
    plain.put(logs.log(logs.OOM_EXECUTOR, command=None))
    d = core.judge(plain.run(1), log=lambda m: None, jev_client=None)
    assert d.action != "adjust" and "no step_default" in d.reason


def test_the_driver_is_adjusted_from_its_own_memory(plain, monkeypatch):
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("driver",))
    plain.put(logs.log(logs.DRIVER_BROADCAST))
    d = core.judge(plain.run(1), log=lambda m: None, jev_client=None)
    assert (d.error_code, d.action, d.applied) == ("driver", "adjust", {"driver.memory": "1536m"})


def test_an_executor_larger_than_any_worker_is_refused(plain, master, monkeypatch):
    """The master says no worker has more than 1.5 GiB: 1536m is the most that can run."""
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("heap",))
    master.set([("app-20260302010003-0001", "orders_etl", 1024)], workers=((1024, 2),))
    plain.put(logs.log(logs.OOM_EXECUTOR))
    d = core.judge(plain.run(1), log=lambda m: None, jev_client=None)
    assert d.action == "escalate" and "largest Standalone worker" in d.reason


def test_a_plain_task_that_ran_spark_and_failed_on_http_is_told_by_that(plain, monkeypatch):
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("http_server_error",))
    plain.put(logs.log(["INFO SparkContext: Running Spark version 4.1.4"], exception=(
        "requests.exceptions.HTTPError", "503 Server Error: Service Unavailable for url: "
        "https://api.example.test/v1/orders")))
    d = core.judge(plain.run(1), log=lambda m: None, jev_client=None)
    assert d.error_code == "http_server_error" and d.action == "retry_after"


# ---------------------------------------------------------------- the deadline

def _deadline(output, duration):
    return logs.log(output, duration=duration, exception=(
        "airflow.sdk.exceptions.AirflowTaskTimeout", "Timeout, PID: 4821"))


def _classify(plain, text):
    plain.put(text)
    ev = spark.JOB_TYPE.collect(tasklog.unit_name(plain.run(1)))
    return spark.JOB_TYPE.classify(ev)


def test_a_driver_that_waits_for_workers_for_ever_is_a_hang(plain):
    cls = _classify(plain, _deadline([[10, logs.NO_RESOURCES], [40, logs.NO_RESOURCES],
                                      [70, logs.NO_RESOURCES]], 1800))
    assert (cls["error_code"], cls["failure_mode"]) == ("hang_no_executors", "standalone_no_resources")


def test_executors_larger_than_every_worker_are_told_apart(plain, master):
    master.set([("app-20260302010003-0001", "orders_etl", 4096)], workers=((2048, 2),))
    cls = _classify(plain, _deadline([[10, logs.NO_RESOURCES]], 1800))
    assert (cls["error_code"], cls["failure_mode"]) == ("hang_no_executors", "standalone_too_large")


FINISHED = ("INFO TaskSetManager: Finished task 7.0 in stage 4.0 (TID 120) in 8127 ms on "
            "172.18.0.5 (executor 0) (8/200)")


def test_tasks_that_stopped_finishing_are_a_hang(plain):
    cls = _classify(plain, _deadline([[20, FINISHED], [30, FINISHED]], 3600))
    assert (cls["error_code"], cls["failure_mode"]) == ("timeout_hung", "spark_no_progress")


def test_tasks_that_kept_finishing_are_only_slow(plain):
    cls = _classify(plain, _deadline([[20, FINISHED], [3590, FINISHED]], 3600))
    assert (cls["error_code"], cls["failure_mode"]) == ("timeout_slow", "spark_progressing")


def test_without_a_finished_task_or_an_event_log_it_is_not_known(plain):
    cls = _classify(plain, _deadline([[20, "WARN Utils: Your hostname resolves to a loopback"]], 3600))
    assert (cls["error_code"], cls["failure_mode"]) == ("timeout_unknown", "no_progress_evidence")


def test_the_event_log_tells_hung_from_slow_when_spark_logs_at_warn(plain, tmp_path, master, monkeypatch):
    master.set([("app-20260302010003-0001", "orders_etl", 1024)])
    evdir = tmp_path / "events"
    evdir.mkdir()
    # last task ended 2026-03-02T01:59:30Z, the task was killed at 02:00:01Z: 31 s
    (evdir / "app-20260302010003-0001").write_text(json.dumps(
        {"Event": "SparkListenerTaskEnd", "Task Info": {"Finish Time": 1772416770000}}) + "\n")
    monkeypatch.setenv("REMEDIATOR_SPARK_EVENT_LOG_DIR", str(evdir))
    cls = _classify(plain, _deadline([[20, "WARN Utils: x"]], 3601))
    assert (cls["error_code"], cls["failure_mode"]) == ("timeout_slow", "spark_progressing")
    assert any("event log" in e for e in cls["evidence"])
