"""The spark-submit wrapper (remediator/spark_submit.py): settings applied to the
command line, the lines it writes for the collector, and that those lines read back as
the evidence an `adjust` rule needs. spark-submit is a fake program
(tests/fakespark.py); the ledger is replaced by a recording stub."""
import json
import pathlib

import pytest

from remediator import cli, config, core, jobtypes, spark_submit
from remediator.jobtypes.spark import airflow_log, collector
from tests import fakespark

REAL = (core.overrides_for, core.record_attempt)
RUN = "scheduled__2026-01-01T00:00:00+00:00"
OOM = ("26/01/01 10:00:00 INFO SparkContext: Running Spark version 4.0.0\n"
       "26/01/01 10:00:01 INFO StandaloneSchedulerBackend: Connected to Spark cluster with "
       "app ID app-20260101100001-0007\n"
       "26/01/01 10:00:09 ERROR Executor: Exception in task 3.0 in stage 2.0 (TID 41)\n"
       "java.lang.OutOfMemoryError: Java heap space\n"
       "\tat java.base/java.util.Arrays.copyOf(Arrays.java:3481)\n")


@pytest.fixture(autouse=True)
def task_log_collector(monkeypatch):
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")


@pytest.fixture
def stub(monkeypatch, tmp_path):
    """A fake spark-submit, a recording ledger, and a log directory."""
    prog = fakespark.make(tmp_path)
    state = {"settings": {}, "recorded": [], "lines": []}
    monkeypatch.setattr(core, "overrides_for", lambda run, log=print: state["settings"])
    monkeypatch.setattr(core, "record_attempt",
                        lambda run, settings, succeeded, log=print:
                        state["recorded"].append((dict(settings), succeeded)))
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.delenv("SPARK_CONF_DIR", raising=False)
    monkeypatch.delenv("SPARK_HOME", raising=False)
    monkeypatch.delenv("REMEDIATOR_HISTORY_URL", raising=False)
    state["prog"] = str(prog)
    state["call"] = lambda: json.loads((tmp_path / "call.json").read_text())

    def go(args, rc=0, output=OOM, **kw):
        out = tmp_path / "out.txt"
        out.write_text(output)
        monkeypatch.setenv("FAKE_SPARK_RC", str(rc))
        monkeypatch.setenv("FAKE_SPARK_OUT", str(out))
        state["lines"].clear()
        return spark_submit.submit("orders", args, spark_submit=state["prog"],
                                   emit=state["lines"].append, echo=False,
                                   workflow_id="daily", task_id="load", run_key=RUN,
                                   attempt=kw.pop("attempt", 1), **kw)
    state["go"] = go
    return state


def _as_task_log(lines, tmp_path, attempt=1, failed=True):
    """The lines as Airflow's JSON task log keeps them; returns the unit name."""
    recs = [{"event": line, "level": "info", "timestamp": f"2026-01-01T10:00:{i % 60:02d}Z"}
            for i, line in enumerate(lines)]
    if failed:
        recs.append({"event": "Task failed with exception", "level": "error",
                     "logger": "task", "timestamp": "2026-01-01T10:01:00Z",
                     "error_detail": [{"exc_type": "RuntimeError", "exc_value": "rc=1"}]})
    name = f"dag_id=daily/run_id={RUN}/task_id=load/attempt={attempt}.log"
    path = pathlib.Path(config.AIRFLOW_LOG_DIR) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in recs))
    return name


# ---------------------------------------------------------------- the command line

ARGS = ["--master", "spark://master:7077", "--executor-memory", "2g", "--num-executors=2",
        "--conf", "spark.sql.shuffle.partitions=200", "--conf=spark.app.tag=x",
        "--py-files", "dep.zip", "job.py", "--date", "2026-01-01", "--conf", "not-an-option"]


def test_parse_splits_options_conf_and_application():
    sub = spark_submit.parse(ARGS)
    assert sub.option("--master") == "spark://master:7077"
    assert sub.option("--num-executors") == "2"
    assert sub.confs == {"spark.sql.shuffle.partitions": "200", "spark.app.tag": "x"}
    # everything from the application on belongs to the job, even a word like --conf
    assert sub.resource == ["job.py", "--date", "2026-01-01", "--conf", "not-an-option"]


def test_a_conf_without_a_value_is_refused():
    with pytest.raises(spark_submit.SubmitError):
        spark_submit.parse(["--conf", "novalue", "job.py"])
    with pytest.raises(spark_submit.SubmitError):
        spark_submit.parse(["--master"])


def test_a_size_replaces_its_flag_and_a_conf_replaces_its_conf():
    out, env = spark_submit.apply(ARGS, {"executor.memory": "3g",
                                         "conf.spark.sql.shuffle.partitions": "400"})
    assert env == {}
    sub = spark_submit.parse(out)
    assert sub.option("--executor-memory") == "3g"
    assert [o for o, _ in sub.opts].count("--executor-memory") == 1
    assert sub.confs["spark.sql.shuffle.partitions"] == "400"
    assert sub.confs["spark.app.tag"] == "x"
    assert out[-5:] == ARGS[-5:]                      # the application is untouched


def test_nothing_to_apply_leaves_the_command_as_given():
    assert spark_submit.apply(ARGS, {}) == (ARGS, {})


def test_an_overhead_and_an_env_variable_are_applied_as_conf():
    out, env = spark_submit.apply(["--master", "yarn", "job.py"],
                                  {"executor.memoryOverhead": "1g", "env.MY_ENV": "1"})
    sub = spark_submit.parse(out)
    assert sub.confs["spark.executor.memoryOverhead"] == "1g"
    assert sub.confs["spark.executorEnv.MY_ENV"] == "1"
    assert env == {"MY_ENV": "1"}


def test_in_local_mode_the_executor_heap_is_the_drivers():
    out, _ = spark_submit.apply(["--master", "local[4]", "--driver-memory", "2g", "job.py"],
                                {"executor.memory": "3g"})
    sub = spark_submit.parse(out)
    assert sub.option("--driver-memory") == "3g"
    assert "spark.executor.memory" not in sub.confs


def test_a_flag_beats_a_conf_so_the_flag_is_what_changes():
    out, _ = spark_submit.apply(["--driver-memory", "1g", "--conf", "spark.driver.memory=1g",
                                 "job.py"], {"driver.memory": "2g"})
    sub = spark_submit.parse(out)
    assert sub.option("--driver-memory") == "2g" and "spark.driver.memory" not in sub.confs


def test_a_path_with_no_place_is_refused():
    with pytest.raises(spark_submit.SubmitError):
        spark_submit.apply(["job.py"], {"nonsense": "1"})


# ---------------------------------------------------------------- what is known of the run

def test_config_has_the_values_a_rule_steps_from():
    cfg = spark_submit.config_of(spark_submit.parse(ARGS), defaults={})
    assert (cfg["master_kind"], cfg["deploy_mode"]) == ("standalone", "client")
    assert (cfg["executor_memory"], cfg["executor_instances"]) == ("2g", 2)
    assert cfg["driver_memory"] == "1g" and "spark.driver.memory" in cfg["defaults"]
    jt = jobtypes.get("spark")
    assert jt.current_value("executor.memory", cfg) == "2g"
    assert jt.current_value("conf.spark.sql.shuffle.partitions", cfg) == "200"


def test_local_mode_takes_the_driver_heap_as_the_executors():
    cfg = spark_submit.config_of(spark_submit.parse(
        ["--master", "local[2]", "--driver-memory", "4g", "job.py"]), defaults={})
    assert cfg["master_kind"] == "local" and cfg["executor_memory"] == "4g"


def test_spark_defaults_conf_is_read_under_the_arguments(tmp_path, monkeypatch):
    (tmp_path / "spark-defaults.conf").write_text(
        "# comment\nspark.executor.memory   6g\nspark.driver.memory=3g\n")
    monkeypatch.setenv("SPARK_CONF_DIR", str(tmp_path))
    cfg = spark_submit.config_of(spark_submit.parse(
        ["--master", "spark://m:7077", "--driver-memory", "5g", "job.py"]))
    assert (cfg["executor_memory"], cfg["driver_memory"]) == ("6g", "5g")


@pytest.mark.parametrize("master,path,blocked", [
    ("local[2]", "executor.memoryOverhead", True),
    ("spark://m:7077", "executor.memoryOverhead", True),
    ("spark://m:7077", "executor.memory", False),
    ("yarn", "executor.memoryOverhead", False),
    ("yarn", "driver.memoryOverhead", True),            # client mode: the driver is local
])
def test_an_overhead_is_refused_where_nothing_has_one(master, path, blocked):
    cfg = spark_submit.config_of(spark_submit.parse(["--master", master, "job.py"]), defaults={})
    why = jobtypes.get("spark").blocked(cfg, path, "2g")
    assert bool(why) is blocked


def test_secret_looking_properties_never_reach_the_log(stub):
    stub["go"](["--master", "local", "--conf", "spark.hadoop.fs.s3a.secret.key=abc123",
                "--conf", "spark.sql.shuffle.partitions=8", "job.py"])
    text = "\n".join(stub["lines"])
    assert "abc123" not in text and "shuffle.partitions" in text


# ---------------------------------------------------------------- running it

def test_a_failed_run_writes_what_the_collector_reads(stub, tmp_path):
    stub["settings"].update({"executor.memory": "3g"})
    res = stub["go"](ARGS, rc=1)
    assert res.rc == 1 and not res.ok and res.app_id == "app-20260101100001-0007"
    call = stub["call"]()["args"]
    assert call[call.index("--executor-memory") + 1] == "3g"
    assert stub["recorded"] == [({"executor.memory": "3g"}, False)]

    name = _as_task_log(stub["lines"], tmp_path)
    ev = airflow_log.collect(name)
    assert ev["task"]["rc"] == 1 and ev["task"]["submits"][0]["name"] == "orders"
    # the attempt's own settings are known: this is what a rule steps from
    jt = jobtypes.get("spark")
    assert jt.current_value("executor.memory", ev["config"]) == "3g"
    assert jt.current_value("conf.spark.sql.shuffle.partitions", ev["config"]) == "200"
    assert "OutOfMemoryError" in json.dumps(ev["log"])
    # INFO noise is dropped, the app id and the error are kept
    spark_lines = [ln for ln in stub["lines"] if ln.startswith("spark| ")]
    assert not any("Running Spark version" in ln for ln in spark_lines)
    assert any("app-20260101100001-0007" in ln for ln in spark_lines)


def test_a_successful_run_is_recorded_as_one(stub):
    res = stub["go"](["--master", "local", "job.py"], rc=0, output="done\n")
    assert res.ok and stub["recorded"] == [({}, True)]
    assert stub["lines"][-1] == "spark-submit orders: rc=0 0s"


def test_a_missing_program_is_a_failure_with_no_exit_code(stub):
    stub["prog"] = "/nonexistent/spark-submit"
    res = stub["go"](["job.py"])
    assert res.rc is None
    assert any("could not start" in ln for ln in stub["lines"])
    assert stub["lines"][-1].startswith("spark-submit orders: rc=None ")
    assert stub["recorded"] == [({}, False)]
    assert airflow_log.SUBMIT_RE.match(stub["lines"][-1])


def test_the_job_still_runs_when_the_ledger_cannot_be_read(stub, monkeypatch):
    def broken(run, log=print):
        raise RuntimeError("ledger down")
    monkeypatch.setattr(core, "overrides_for", broken)
    res = stub["go"](["--master", "local", "job.py"], rc=0, output="")
    assert res.ok and any("could not read overrides" in ln for ln in stub["lines"])


def test_an_override_with_no_place_is_not_submitted_half_applied(stub):
    stub["settings"].update({"nonsense": "1"})
    res = stub["go"](["--master", "local", "job.py"])
    assert res.ok and stub["call"]()["args"] == ["--master", "local", "job.py"]


def test_the_run_is_read_from_airflows_variables(monkeypatch):
    for k, v in {"AIRFLOW_CTX_DAG_ID": "d", "AIRFLOW_CTX_TASK_ID": "t",
                 "AIRFLOW_CTX_DAG_RUN_ID": RUN, "AIRFLOW_CTX_TRY_NUMBER": "2"}.items():
        monkeypatch.setenv(k, v)
    run = spark_submit.identity(None)
    assert (run.workflow_id, run.task_id, run.run_key, run.attempt, run.job) == \
        ("d", "t", RUN, 2, "t")
    assert run.job_type == "spark" and run.identified


def test_the_cli_runs_it_and_returns_its_exit_code(stub, monkeypatch):
    out = stub["prog"]
    monkeypatch.setenv("FAKE_SPARK_RC", "3")
    code = cli.main(["spark-submit", "--job", "orders", "--spark-submit", out, "--workflow-id",
                     "daily", "--task-id", "load", "--run-id", RUN, "--try-number", "1",
                     "--no-echo", "--", "--master", "local[2]", "job.py", "--x", "1"])
    assert code == 3
    assert stub["call"]()["args"] == ["--master", "local[2]", "job.py", "--x", "1"]
    assert stub["recorded"] == [({}, False)]


# ---------------------------------------------------------------- the History Server

def test_a_failed_run_carries_the_history_servers_record(stub, tmp_path, monkeypatch):
    seen = {}

    def history(app_id):
        seen["url"], seen["app"] = config.HISTORY_URL, app_id
        return {"failed_stages": [{"stage_id": 2, "num_tasks": 8, "failure_reason": "boom"}],
                "executor_peaks": [], "sql_ops": ["Execute AppendData"], "sql_has_python": False}

    monkeypatch.setattr(collector, "history_signals", history)
    monkeypatch.setattr(collector, "write_signals", lambda app, log: {
        "state": "none", "code": "no_write_query", "queries": 1, "write_queries": 0})
    before = config.HISTORY_URL
    stub["go"](["--master", "spark://m:7077", "job.py"], rc=1,
               history_url="http://history:18080/api/v1/")
    assert seen == {"url": "http://history:18080/api/v1", "app": "app-20260101100001-0007"}
    assert config.HISTORY_URL == before
    ev = airflow_log.collect(_as_task_log(stub["lines"], tmp_path))
    assert ev["history"]["failed_stages"][0]["num_tasks"] == 8
    assert ev["writes"]["code"] == "no_write_query"
    # a task log alone says nothing about writes; with the History Server it does
    monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
    w = jobtypes.get("spark").written(ev, {})
    assert (w["verdict"], w["code"]) == ("none", "no_write_query")


def test_without_a_history_url_nothing_is_read(stub, tmp_path, monkeypatch):
    monkeypatch.setattr(collector, "history_signals",
                        lambda app: pytest.fail("History Server was read"))
    stub["go"](["--master", "spark://m:7077", "job.py"], rc=1)
    ev = airflow_log.collect(_as_task_log(stub["lines"], tmp_path))
    assert "writes" not in ev and ev["history"]["failed_stages"] == []
    assert jobtypes.get("spark").written(ev, {})["code"] == "no_evidence"


def test_a_history_server_that_fails_does_not_change_the_outcome(stub, monkeypatch):
    def boom(app_id):
        raise OSError("refused")
    monkeypatch.setattr(collector, "history_signals", boom)
    res = stub["go"](["--master", "spark://m:7077", "job.py"], rc=1,
                     history_url="http://history:18080/api/v1")
    assert res.rc == 1 and any("history unreadable" in ln for ln in stub["lines"])


# ---------------------------------------------------------------- the whole loop

BROADCAST = ("26/01/01 10:00:09 ERROR TaskSetManager: Task failed\n"
             "org.apache.spark.sql.errors.SparkOutOfMemoryError: Not enough memory to build "
             "and broadcast the table to all worker nodes. As a workaround, you can either "
             "disable broadcast by setting spark.sql.autoBroadcastJoinThreshold to -1 or "
             "increase the spark driver memory by setting spark.driver.memory to a higher "
             "value.\n")


@pytest.fixture
def loop(world, stub, monkeypatch, tmp_path):
    """The real wrapper, ledger rules and spark job type on the in-memory ledger: one
    function plays an attempt and returns what the next one is judged to need."""
    monkeypatch.setattr(core, "overrides_for", REAL[0])
    monkeypatch.setattr(core, "record_attempt", REAL[1])
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")

    def attempt(n, output=BROADCAST, rc=1, args=("--master", "local[2]", "job.py")):
        res = stub["go"](list(args), rc=rc, output=output, attempt=n)
        run = spark_submit.identity("orders", workflow_id="daily", task_id="load",
                                    run_key=RUN, attempt=n)
        if res.ok:
            return res, None
        _as_task_log(stub["lines"], tmp_path, attempt=n)
        return res, core.judge(run, log=lambda m: None, jev_client=None)
    return attempt


def test_an_adjusted_setting_is_applied_to_the_next_attempt(loop, stub):
    res, d = loop(1)
    assert res.rc == 1 and (d.action, d.error_code) == ("adjust", "driver")
    assert (d.suggest_path if hasattr(d, "suggest_path") else None) in (None, "driver.memory")
    res, d = loop(2, output="done\n", rc=0)
    args = stub["call"]()["args"]
    assert args[args.index("--driver-memory") + 1] == "1536m"
    assert res.settings == {"driver.memory": "1536m"}


def test_a_step_starts_from_the_value_the_wrapper_knows(loop, stub):
    """A driver given 4g steps up from 4g, not from Spark's default."""
    args = ("--master", "local[2]", "--driver-memory", "4g", "job.py")
    _, d = loop(1, args=args)
    assert d.action == "adjust"
    loop(2, output="done\n", rc=0, args=args)
    got = stub["call"]()["args"]
    assert got[got.index("--driver-memory") + 1] == "6g"


def test_a_job_nobody_declared_safe_is_held_by_default(loop, monkeypatch):
    """The hold applies to a spark-submit task as to any other job."""
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    _, d = loop(1)
    assert d.action == "escalate" and "not declared re-run safe" in d.reason
    assert not d.retry
