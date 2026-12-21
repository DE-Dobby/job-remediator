"""Verification declared once per task and resolved for each run."""
from __future__ import annotations

import datetime
import json
import os
import sys
from contextlib import closing

import pytest

from remediator import (cli, config, core, declared, iceberg_check, ledger, spark_submit,
                        taskcheck)
from remediator import verification as v

needs_db = pytest.mark.skipif(not os.getenv("REMEDIATOR_TEST_DSN"), reason="needs Postgres")
DAG, TASK = "daily", "load"
ROWS = [{"id": 1}, {"id": 2}]


def declaration(**verify):
    return {"workflow_id": DAG, "task_id": TASK, "external_writes": "none", "outputs": [
        {"identifier": "checks.sales.orders_{ds_nodash}",
         "verify": {"expected": "/data/{ds}.json", **verify}}]}


def load(tmp_path, job):
    path = tmp_path / "job_outputs.yaml"
    path.write_text(json.dumps({"jobs": [job]}))
    return cli.load_outputs(path)


def test_a_verify_declaration_needs_only_the_table_the_source_and_one_promise(tmp_path):
    [job] = load(tmp_path, declaration())
    assert job["scheduler"] == config.SCHEDULER
    assert v.SCOPE.items() <= dict(job["outputs"][0], external_writes="none").items()


@pytest.mark.parametrize("change, said", [
    (lambda j: j.pop("external_writes"), "external_writes: none"),
    (lambda j: j["outputs"][0].update(rerun_safe="yes"), "rerun_safe must be 'no'"),
    (lambda j: j["outputs"][0].update(identifier="checks.sales.orders"), "per-run placeholder"),
    (lambda j: j["outputs"][0]["verify"].pop("expected"), "verify.expected is missing"),
    (lambda j: j["outputs"][0]["verify"].update(expected="m/{ds}.json"), "absolute file path"),
    (lambda j: j["outputs"][0]["verify"].update(expect="x"), "unknown key"),
    (lambda j: j["outputs"].append({"kind": "path", "identifier": "x"}), "exactly one output"),
    (lambda j: j["outputs"][0].pop("verify") and j.update(scheduler="s")
     or j["outputs"][0].update(kind="iceberg_table"), "needs `verify:`"),
])
def test_a_wrong_declaration_says_what_is_wrong(tmp_path, change, said):
    job = declaration()
    change(job)
    with pytest.raises(ValueError, match=said):
        load(tmp_path, job)


def test_placeholders_come_from_the_runs_own_context_and_anything_unclear_holds():
    run = core.RunIdentity("load", "scheduled__2026-03-01T00:00:00+00:00", 1)
    other = core.RunIdentity("load", "scheduled__2026-03-01T00:00:00-00:00", 1)
    context = {"logical_date": datetime.datetime(2026, 3, 1, 2, tzinfo=datetime.timezone(
        datetime.timedelta(hours=9))), "params": {"shop": "a"}}
    values = declared.variables(run, context, env={})
    assert (values["ds"], values["params.shop"]) == ("2026-02-28", "a")      # UTC, as Airflow
    from_env = declared.variables(run, env={"AIRFLOW_CTX_LOGICAL_DATE": "2026-03-01T00:00:00+00:00"})
    assert from_env["ds_nodash"] == "20260301"
    assert declared.fill("c.s.t_{run_id}", values, table=True) != declared.fill(
        "c.s.t_{run_id}", declared.variables(other, env={}), table=True)
    for template, given, said in [
            ("c.s.t_{ds_nodash}", {}, "no logical date"),
            ("c.s.t_{conf.day}", {}, "--conf"),
            ("c.s.t_{ds}", values, "ds_nodash"),
            ("/m/{conf.day}.json", {"conf.day": "../../etc"}, "cannot go into")]:
        with pytest.raises(declared.Held, match=said):
            declared.fill(template, given, table=template.startswith("c."))


def test_the_expectation_is_read_and_never_made_up(tmp_path, monkeypatch):
    path = tmp_path / "2026-03-01.json"
    spec = {"expected": str(tmp_path / "{ds}.json")}
    values = {"ds": "2026-03-01"}
    with pytest.raises(declared.Held, match="does not exist"):
        declared.expectation(spec, values)
    for text, said in [("{}", "exactly one"), ("[1]", "exactly one"), ("x", "as JSON"),
                       ('{"digest": "abc"}', "64-character"), ('{"rows": [{"a": 1.5}]}', "compared")]:
        path.write_text(text)
        with pytest.raises(declared.Held, match=said):
            declared.expectation(spec, values)
    path.write_text(json.dumps({"rows": ROWS, "version": "v7"}))
    assert declared.expectation(spec, values) == (v.digest(ROWS), "v7")
    (tmp_path / "expect_hook.py").write_text("def rows(values):\n    return [{'id': 1}, {'id': 2}]\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    assert declared.expectation({"expected": "expect_hook:rows"}, values) == (v.digest(ROWS), None)


@pytest.fixture
def daily(db, tmp_path, monkeypatch):
    """A declared task, its catalog, and `run(day, rows)` submitting through the wrapper."""
    pa = pytest.importorskip("pyarrow")
    load_catalog = pytest.importorskip("pyiceberg.catalog").load_catalog
    props = {"type": "sql", "uri": f"sqlite:///{tmp_path}/db", "warehouse": f"file://{tmp_path}/wh"}
    for key, val in props.items():
        monkeypatch.setenv("PYICEBERG_CATALOG__CHECKS__" + key.upper(), val)
    catalog = load_catalog("checks", **props)
    # PyIceberg reads its environment once, at import: give this process's checks the
    # settings; the processes that open and read the table get them anew
    monkeypatch.setattr(iceberg_check, "_load_catalog", lambda name: load_catalog(name, **props))
    catalog.create_namespace("sales")
    catalog.create_table("sales.orders_like", schema=pa.schema([("id", pa.int64())]))
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    job = declaration(expected=str(tmp_path / "{ds}.json"),
                      create_like="checks.sales.orders_like")
    ledger.sync_outputs(db["conn"], load(tmp_path, job))
    driver = tmp_path / "driver.py"
    # A job that writes the table it is told to; it takes nothing else about the run
    driver.write_text("""
import os, sys, json
from pyiceberg.catalog import load_catalog
import pyarrow as pa
print('local-1234567890123')
table = load_catalog("checks").load_table(tuple(os.environ["JR_TARGET"].split(".")[1:]))
table.append(pa.Table.from_pylist(json.loads(sys.argv[1])), snapshot_properties={
    "jr-request": os.environ["JR_REQUEST"], "spark.app.id": "local-1234567890123"})
""")

    def manifest(day, rows=ROWS):
        (tmp_path / f"{day}.json").write_text(json.dumps({"rows": rows}))

    def identity(day, attempt=1, run_id=None):
        return core.RunIdentity("load", run_id or f"scheduled__{day}", attempt,
                                scheduler=config.SCHEDULER, workflow_id=DAG, task_id=TASK)

    def run(day, rows=ROWS, attempt=1, run_id=None, **given):
        lines = []
        context = {"logical_date": datetime.datetime.fromisoformat(f"{day}T00:00:00+00:00")}
        res = spark_submit.submit("load", [str(driver), json.dumps(rows)], context=context,
                                  run=identity(day, attempt, run_id), spark_submit=sys.executable,
                                  emit=lines.append, **given)
        return res, "\n".join(lines)

    def outcome(day, attempt=1, run_id=None):
        with closing(ledger.connect()) as conn:
            ids = ledger.ensure_run(conn, identity(day, attempt, run_id))
            return ledger.verification_for(conn, ids, identity(day, attempt, run_id))

    return run, manifest, outcome, identity, catalog


@needs_db
def test_one_declaration_serves_every_later_run_and_wrong_output_is_held(daily):
    run, manifest, outcome, _, catalog = daily
    for day in ("2026-03-01", "2026-03-02", "2026-03-03"):
        rows = [{"id": int(day[-2:])}]
        manifest(day, rows)
        res, log = run(day, rows)
        assert res.ok, log
        proof = outcome(day)
        assert proof["outcome"] == "verified"
        assert proof["contract"]["target"] == f"checks.sales.orders_{day.replace('-', '')}"
    manifest("2026-03-04")
    res, log = run("2026-03-04", ROWS[:1])
    assert not res.ok and "output multiset mismatch" in log
    res, log = run("2026-03-05")                                   # nobody wrote a manifest
    assert not res.ok and "the upstream step must write it" in log
    assert "2026-03-05.json" in outcome("2026-03-05")["result"]    # the judgment says it too


@needs_db
def test_two_runs_cannot_both_take_one_table(daily):
    run, manifest, _, identity, _ = daily
    manifest("2026-03-01")
    values = {"ds": "2026-03-01", "ds_nodash": "20260301"}
    for one in ("a", "b"):
        core.overrides_for(identity("2026-03-01", run_id=one), log=lambda m: None, verifying=True)
    with closing(v.Reader()) as reader:
        v.prepare(identity("2026-03-01", run_id="a"), None, "client", reader, values)
    with closing(v.Reader()) as reader, pytest.raises(declared.Held, match="another run already"):
        v.prepare(identity("2026-03-01", run_id="b"), None, "client", reader, values)


@needs_db
def test_after_a_setup_hold_the_fixed_run_can_be_cleared_and_run_again(daily):
    run, manifest, outcome, _, _ = daily
    res, log = run("2026-03-01")
    assert not res.ok and outcome("2026-03-01")["never_started"]
    manifest("2026-03-01")
    res, log = run("2026-03-01", attempt=2)
    assert res.ok, log


@needs_db
def test_a_task_that_declares_verify_takes_no_hand_written_contract(daily):
    run, manifest, *_ = daily
    manifest("2026-03-01")
    res, log = run("2026-03-01", verification={"run_key": "x"})
    assert not res.ok and "remove the verification= argument" in log


@needs_db
def test_the_check_command_says_what_is_ready_and_what_is_missing(daily, db, monkeypatch):
    run, manifest, *_ = daily
    monkeypatch.delenv("REMEDIATOR_HISTORY_URL", raising=False)
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")

    def check(date="2026-03-01"):
        found = taskcheck.checks(db["conn"], f"{DAG}.{TASK}", date)
        return {c.name: (c.level, c.detail) for c in found}

    before = check()
    assert before["expected output"][0] == "warn" and "does not exist" in before["expected output"][1]
    assert before["history url"][0] == "FAIL"
    assert before["table"][0] == "ok" and "will be created" in before["table"][1]
    manifest("2026-03-01")
    assert check()["expected output"][0] == "ok"
    assert run("2026-03-01")[0].ok
    assert "already has data" in check()["table"][1]
    missing = taskcheck.checks(db["conn"], "daily.other", None)
    assert missing[0].level == "FAIL" and "declares no output" in missing[0].detail


def test_airflow_log_dir_is_read_without_importing_airflow(monkeypatch, tmp_path):
    """Inside a task `import airflow` fails half way, so the wrapper must not try it."""
    for name in ("AIRFLOW_CONFIG", "AIRFLOW_HOME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setitem(sys.modules, "airflow", None)      # any import of it fails
    monkeypatch.setitem(sys.modules, "airflow.configuration", None)
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    assert spark_submit._airflow_log_dir() is None
    (tmp_path / "logs").mkdir()
    assert spark_submit._airflow_log_dir() == str(tmp_path / "logs")
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "airflow.cfg").write_text(
        "[logging]\nbase_log_folder = %s/elsewhere\nlog_format = %%(asctime)s\n" % tmp_path)
    assert spark_submit._airflow_log_dir() == str(tmp_path / "elsewhere")


def test_table_is_opened_in_its_own_process_and_says_why_it_cannot(monkeypatch):
    pytest.importorskip("pyiceberg")
    monkeypatch.delenv("PYICEBERG_CATALOG__NOCATALOG__URI", raising=False)
    with pytest.raises(declared.Held, match="catalog 'nocatalog' cannot be used"):
        declared._open_apart(60, "nocatalog.sales.orders", None)
