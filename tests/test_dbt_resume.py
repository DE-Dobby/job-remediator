"""`remediator dbt`: what a retried attempt runs, and what the failure is judged as.

The dbt here is a stand-in that writes run_results.json the way dbt-core 1.12 does; the
runs against a real dbt, PostgreSQL and Airflow are recorded in docs/dbt.md.
"""
from __future__ import annotations

import json
import os
import stat
import sys

import pytest

from remediator import config, dbt_resume
from remediator.jobtypes import airflow_task

FAKE = '''#!{python}
import json, os, pathlib, sys
here = pathlib.Path({here!r})
args = sys.argv[1:]
if args == ["--version"]:
    print((here / "version").read_text() if (here / "version").exists()
          else "Core:\\n  - installed: 1.12.8")
    sys.exit(0)
with open(here / "calls", "a") as f:
    f.write(json.dumps(args) + "\\n")
plan = json.loads((here / "plan.json").read_text())
if plan is not None:
    target = pathlib.Path(args[args.index("--target-path") + 1]
                          if "--target-path" in args else "target")
    target.mkdir(exist_ok=True)
    results = [{{"unique_id": u, "status": s, "message": m}} for u, s, m in plan]
    (target / "run_results.json").write_text(json.dumps({{"results": results}}))
    nodes = {{u: {{"resource_type": "model", "config": {{"materialized":
             "incremental" if "append" in u else "table"}}}} for u, _, _ in plan}}
    (target / "manifest.json").write_text(json.dumps({{"nodes": nodes}}))
sys.exit(0 if plan and all(s in ("success", "pass") for _, s, _ in plan) else 1)
'''

REFUSED = "connection to server at \"db\", port 5432 failed: Connection refused"
SYNTAX = 'Database Error syntax error at or near "selec"'
LOST = "server closed the connection unexpectedly"
FIRST = [["model.p.a", "success", "OK"], ["model.p.b", "error", REFUSED],
         ["model.p.c", "skipped", ""]]
REST = [["model.p.b", "success", "OK"], ["model.p.c", "success", "OK"]]


class Task:
    def __init__(self, tmp_path, monkeypatch, capsys):
        self.here, self.monkeypatch, self.capsys = tmp_path, monkeypatch, capsys
        self.project = tmp_path / "project"
        self.project.mkdir()
        (self.project / "dbt_project.yml").write_text("name: p\n")
        (self.project / "profiles.yml").write_text("p: {}\n")
        (self.project / "m.sql").write_text("select '{{ env_var(\"SOURCE\", \"x\") }}'")
        fake = tmp_path / "dbt"
        fake.write_text(FAKE.format(python=sys.executable, here=str(tmp_path)))
        fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
        monkeypatch.setattr(config, "DBT_BIN", str(fake))
        monkeypatch.setattr(config, "DBT_STATE_DIR", None)
        monkeypatch.setattr(config, "DBT_RESUME", True)
        monkeypatch.chdir(self.project)
        for name in [k for k in os.environ if k.startswith("DBT_")] + ["SOURCE"]:
            monkeypatch.delenv(name, raising=False)

    def run(self, attempt, plan, *args, run_id="r1", map_index=-1, command=("build",),
            late=0):
        """Run one attempt; return (exit code, the dbt command line, the output)."""
        for name, value in (("DAG_ID", "d"), ("TASK_ID", "t"), ("DAG_RUN_ID", run_id),
                            ("TRY_NUMBER", attempt), ("MAP_INDEX", map_index)):
            self.monkeypatch.setenv(f"AIRFLOW_CTX_{name}", str(value))
        self.monkeypatch.setenv("AIRFLOW_CTX_RESCHEDULE_COUNT", str(late))
        (self.here / "plan.json").write_text(json.dumps(plan))
        code = dbt_resume.main([*command, "--profiles-dir", ".", *args])
        line = json.loads((self.here / "calls").read_text().splitlines()[-1])
        return code, line, self.capsys.readouterr().out

    def folder(self, attempt):
        return next(self.project.glob(f"target/remediator/runs/*/*/attempt-{attempt}"))


@pytest.fixture
def task(tmp_path, monkeypatch, capsys):
    return Task(tmp_path, monkeypatch, capsys)


def test_a_retry_runs_dbt_retry_and_succeeds_only_when_every_node_has(task):
    code, line, out = task.run(1, FIRST, "--select", "tag:x", "--target", "prod")
    assert code == 1 and line[0] == "build"
    assert out.rstrip().endswith("remediator dbt verdict: db_unavailable connection_refused")

    code, line, out = task.run(2, REST, "--select", "tag:x", "--target", "prod")

    assert code == 0 and line[0] == "retry" and "--select" not in line
    assert line[line.index("--target") + 1] == "prod"
    assert "all 3 node(s) of the selection have succeeded" in out
    assert (task.project / "target" / "run_results.json").is_file()


def test_a_node_dbt_retry_left_out_fails_the_task(task):
    task.run(1, FIRST)

    code, _, out = task.run(2, REST[:1])

    assert code == 1 and "not run by dbt retry: model.p.c" in out


@pytest.mark.parametrize("spoil, why", [
    (lambda t: (t.folder(1) / "run_results.json").unlink(), "missing or damaged"),
    (lambda t: (t.folder(1) / "run_results.json").write_text('{"results": []}'), "damaged"),
    (lambda t: (t.folder(1) / "state.json").write_text("{"), "missing or damaged"),
    (lambda t: __import__("shutil").rmtree(t.project / "target"), "left no state here"),
    (lambda t: (t.project / "m.sql").write_text("select 2"), "files or profiles.yml changed"),
    (lambda t: (t.project / "profiles.yml").write_text("p: {a: 1}"), "profiles.yml changed"),
    (lambda t: t.monkeypatch.setenv("DBT_SCHEMA", "other"), "environment variable"),
])
def test_state_that_cannot_be_trusted_runs_the_whole_command(task, spoil, why):
    task.run(1, FIRST)
    spoil(task)

    _, line, out = task.run(2, REST)

    assert line[0] == "build" and why in out


@pytest.mark.parametrize("other", [
    {"run_id": "r2"}, {"map_index": 1}, {"command": ("run",)}, {"args": ("--vars", "{d: 2}")},
])
def test_another_run_map_index_or_command_has_no_state_to_take(task, other):
    args = other.pop("args", ())
    task.run(1, FIRST)

    _, line, out = task.run(2, REST, *args, **other)

    assert line[0] != "retry" and "left no state here" in out


def test_another_runs_write_with_other_vars_is_not_built_upon(task):
    task.run(1, FIRST, "--vars", "{d: 1}")
    task.run(1, [["model.p.a", "success", "OK"]], "--vars", "{d: 2}", run_id="r2")

    _, line, out = task.run(2, REST, "--vars", "{d: 1}")

    assert line[0] == "build" and "has written to the same target" in out


def test_another_runs_write_with_the_same_inputs_leaves_the_resume(task):
    task.run(1, FIRST)
    task.run(1, FIRST, run_id="r2")

    assert task.run(2, REST)[1][0] == "retry"
    assert task.run(2, REST, run_id="r2")[1][0] == "retry"


def test_an_attempt_dbt_could_not_start_keeps_the_place(task):
    task.run(1, FIRST)

    code, _, out = task.run(2, None)
    assert code == 1 and "without run_results.json" in out

    assert task.run(3, REST)[1][0] == "retry"


def test_a_first_attempt_without_results_leaves_nothing_to_resume(task):
    task.run(1, None)

    _, line, out = task.run(2, REST)

    assert line[0] == "build" and "before dbt wrote run_results.json" in out


def test_a_failed_test_beside_a_passing_error_runs_the_whole_command(task):
    task.run(1, [*FIRST, ["test.p.t", "fail", "Got 3 results"]])

    _, line, out = task.run(2, REST)

    assert line[0] == "build" and "a test failed" in out


def test_state_that_cannot_be_saved_changes_nothing_dbt_did(task, monkeypatch):
    def full(*_):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(dbt_resume, "_write_json", full)

    code, line, out = task.run(1, [["model.p.a", "success", "OK"]])

    assert code == 0 and line == ["build", "--profiles-dir", "."]
    assert "nothing can be saved" in out


@pytest.mark.parametrize("failed, verdict", [
    (["model.p.b", "error", SYNTAX], "non_resource sql_error"),
    (["model.p.b", "error", 'column "amount" does not exist'], "non_resource sql_error"),
    (["test.p.t", "fail", "Got 3 results"], "validation_failed check_failed"),
])
def test_errors_in_sql_or_data_are_named_so_and_cleared_tasks_run_whole(task, failed, verdict):
    _, _, out = task.run(1, [FIRST[0], failed])
    assert out.rstrip().endswith(f"verdict: {verdict}")

    _, line, out = task.run(2, REST)

    assert line[0] == "build" and ("SQL or the data" in out or "a test failed" in out)


def test_mixed_failures_are_listed_apart_and_resumed_for_the_passing_ones(task):
    _, _, out = task.run(1, [*FIRST, ["model.p.d", "error", SYNTAX]])

    assert "may pass on a retry" in out and "a retry does not fix it" in out
    assert out.rstrip().endswith("verdict: db_unavailable connection_refused")
    _, line, out = task.run(2, [*REST, ["model.p.d", "error", SYNTAX]])
    assert line[0] == "retry" and out.rstrip().endswith("verdict: non_resource sql_error")


@pytest.mark.parametrize("uid, verdict", [
    ("model.p.table", "db_unavailable connection_broke_repeatable"),
    ("model.p.append", "connection_lost db_lost"),
])
def test_a_lost_connection_counts_only_where_a_second_run_could_write_twice(task, uid, verdict):
    _, _, out = task.run(1, [[uid, "error", LOST]])

    assert out.rstrip().endswith(f"verdict: {verdict}")


@pytest.mark.parametrize("config_, again", [
    ({"materialized": "view"}, True),
    ({"materialized": "incremental", "unique_key": "id"}, True),
    ({"materialized": "incremental"}, False),
    ({"materialized": "incremental", "unique_key": "id", "incremental_strategy": "append"}, False),
    ({"materialized": "table", "post-hook": [{"sql": "insert …"}]}, False),
    ({"materialized": "my_materialization"}, False),
])
def test_repeatable(config_, again):
    assert dbt_resume.repeatable({"resource_type": "model", "config": config_}) is again


def test_the_policy_reads_the_verdict_over_the_error_lines():
    task = {"exceptions": [{"class": "AirflowException",
                            "message": "Bash command failed. The command returned a "
                                       "non-zero exit code 1."}],
            "output_tail": [REFUSED, "remediator dbt verdict: non_resource sql_error",
                            "Command exited with return code 1"]}

    got = airflow_task.classify({"task": task})

    assert (got["error_code"], got["failure_mode"]) == ("non_resource", "sql_error")


def test_outside_airflow_and_other_commands_go_to_dbt_unchanged(task):
    task.run(1, FIRST, command=("compile",))
    assert json.loads((task.here / "calls").read_text())[0] == "compile"
    task.monkeypatch.delenv("AIRFLOW_CTX_MAP_INDEX")
    (task.here / "plan.json").write_text("null")

    dbt_resume.main(["build"])

    assert json.loads((task.here / "calls").read_text().splitlines()[-1]) == ["build"]
    assert "running the command as written" in task.capsys.readouterr().out


@pytest.mark.parametrize("said", ["dbt 2.0.20", "dbt-oss 2.0.15", ""])
def test_a_dbt_that_is_not_core_1_runs_as_written_on_every_attempt(task, said):
    (task.here / "version").write_text(said)

    for attempt in (1, 2):
        _, line, out = task.run(attempt, FIRST)

        assert line == ["build", "--profiles-dir", "."]
        assert "resume needs dbt Core 1.x" in out and "verdict" not in out
    assert not (task.project / "target" / "remediator").exists()


def test_a_dbt_ended_by_a_signal_exits_as_it_would_in_a_shell(task, monkeypatch):
    monkeypatch.setattr(dbt_resume.subprocess, "call", lambda line: -11)
    monkeypatch.setattr(dbt_resume, "not_core_1", lambda binary: None)

    assert dbt_resume.main(["compile"]) == 139


@pytest.mark.parametrize("index, said", [(0, "0"), (1, "1"), (-1, "-1"), (None, "-1")])
@pytest.mark.parametrize("others", [{}, {"team": "x"}])
def test_the_plugin_adds_the_map_index_to_other_context_vars(index, said, others):
    pytest.importorskip("airflow")
    from types import SimpleNamespace

    import pluggy
    from airflow import policies

    from remediator.adapters import airflow_plugin

    class Other:
        @staticmethod
        @policies.hookimpl
        def get_airflow_context_vars(context):
            return others

    manager = pluggy.PluginManager(policies.local_settings_hookspec.project_name)
    manager.add_hookspecs(policies)
    manager.register(airflow_plugin)
    manager.register(Other)                       # last, as airflow_local_settings is

    got = manager.hook.get_airflow_context_vars(
        context={"task_instance": SimpleNamespace(map_index=index)})

    assert got == {"map_index": said, "reschedule_count": "0", **others}


@pytest.mark.parametrize("env, expected", [("0", 0), ("1", 1), ("-1", -1), (None, -1)])
def test_the_spark_wrapper_names_the_instance_the_policy_names(env, expected):
    from types import SimpleNamespace

    from remediator import spark_submit

    variables = {"AIRFLOW_CTX_DAG_ID": "d", "AIRFLOW_CTX_TASK_ID": "t",
                 "AIRFLOW_CTX_DAG_RUN_ID": "r", "AIRFLOW_CTX_TRY_NUMBER": "2"}
    if env is not None:
        variables["AIRFLOW_CTX_MAP_INDEX"] = env
    ti = SimpleNamespace(dag_id="d", task_id="t", try_number=2, map_index=expected)

    wrapper = spark_submit.identity("job", env=variables)
    policy = spark_submit.identity("job", {"ti": ti, "run_id": "r"}, env={})

    assert wrapper.map_index == expected
    assert wrapper == policy


# ---------------------------------------------------------------- late runs (recover.py)

THREE = [["model.p.a", "success", "OK"], ["model.p.b", "error", REFUSED],
         ["model.p.c", "error", REFUSED]]
B_ONLY = [["model.p.b", "success", "OK"], ["model.p.c", "error", REFUSED]]
C_ONLY = [["model.p.c", "success", "OK"]]


def _resumed_from(task, attempt):
    saved = json.loads((task.folder(attempt) / "from" / "run_results.json").read_text())
    return sorted(r["unique_id"] for r in saved["results"] if r["status"] != "success")


def test_a_late_run_resumes_from_the_run_just_before_it_with_no_retries(task):
    """A reschedule keeps the try number."""
    assert task.run(1, THREE)[0] == 1
    code, line, _ = task.run(1, B_ONLY, late=1)
    assert line[0] == "retry" and code == 1
    code, line, _ = task.run(1, C_ONLY, late=2)
    assert line[0] == "retry" and code == 0
    assert _resumed_from(task, 1) == ["model.p.c"]


def test_a_late_run_does_not_lose_progress_made_since_the_previous_try(task):
    task.run(1, THREE)
    task.run(2, THREE[1:])
    task.run(3, B_ONLY, late=0)
    code, line, _ = task.run(3, C_ONLY, late=1)
    assert line[0] == "retry" and code == 0
    assert _resumed_from(task, 3) == ["model.p.c"]


def test_a_late_run_that_got_no_results_keeps_the_place(task):
    """The warehouse is still down: dbt ends without writing run_results.json."""
    task.run(1, THREE)
    task.run(1, B_ONLY, late=1)
    for late in (2, 3):
        assert task.run(1, None, late=late)[0] == 1
    code, line, _ = task.run(1, C_ONLY, late=4)
    assert line[0] == "retry" and code == 0
    assert _resumed_from(task, 1) == ["model.p.c"]


def test_a_first_run_never_reads_what_is_left_under_its_own_number(task):
    """A DAG run deleted and triggered again with the same id starts at try 1."""
    task.run(1, THREE)
    _, line, _ = task.run(1, THREE)
    assert line[0] == "build"


@pytest.mark.parametrize("failed", [["model.p.b", "error", SYNTAX],
                                    ["test.p.t", "fail", "Got 3 results"]])
def test_a_late_run_keeps_the_rules_for_running_everything_again(task, failed):
    task.run(1, THREE)
    task.run(1, [failed], late=1)
    _, line, _ = task.run(1, THREE, late=2)
    assert line[0] == "build"               # by a person's clear or another cause


def test_another_runs_writes_are_remembered_across_late_runs(task):
    task.run(1, THREE)
    task.run(1, B_ONLY, late=1)
    written = list(task.project.glob("target/remediator/writes/*.json"))
    assert len(written) == 2


def test_the_plugin_says_how_often_the_try_was_rescheduled():
    from types import SimpleNamespace

    pytest.importorskip("airflow")
    from airflow import policies

    pluggy = pytest.importorskip("pluggy")
    from remediator.adapters import airflow_plugin
    manager = pluggy.PluginManager(policies.local_settings_hookspec.project_name)
    manager.add_hookspecs(policies)
    manager.register(airflow_plugin)
    got = manager.hook.get_airflow_context_vars(context={
        "task_instance": SimpleNamespace(map_index=-1), "task_reschedule_count": 3})
    assert got["reschedule_count"] == "3"
