"""The quickstart stack's files agree with each other and with the code. Docker is not run
here (docs/quickstart.md says how it was); these catch the drift that would break it."""
import ast
import pathlib

import pytest
import yaml

from remediator import cli

ROOT = pathlib.Path(__file__).resolve().parent.parent
QS = ROOT / "examples" / "quickstart"


def test_the_sample_dags_are_valid_python_and_named_in_the_declarations():
    tree = ast.parse((QS / "dags" / "quickstart.py").read_text())
    ids = {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
           and isinstance(n.value, str) and n.value.startswith("quickstart_")}
    jobs = cli.load_outputs(QS / "job_outputs.yaml")
    assert {j["workflow_id"] for j in jobs} <= ids
    assert {(j["task_id"], j["outputs"][0]["rerun_safe"]) for j in jobs} == {
        ("build_report", "yes"), ("charge", "no")}
    assert {j["scheduler"] for j in jobs} == {"airflow:quickstart"}


def test_the_compose_file_limits_every_container_and_binds_to_localhost():
    compose = yaml.safe_load((QS / "docker-compose.yml").read_text())
    for name, svc in compose["services"].items():
        assert svc.get("mem_limit") and svc.get("cpus"), f"{name} has no resource limit"
        for port in svc.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), f"{name} publishes {port} to everyone"
    env = compose["services"]["airflow"]["environment"]
    assert env["REMEDIATOR_SCHEDULER"] == "airflow:quickstart"
    assert env["REMEDIATOR_POLICY"].startswith("${REMEDIATOR_POLICY:-observe}")


def test_the_image_only_sees_what_it_installs():
    text = (ROOT / ".dockerignore").read_text().splitlines()
    assert text.count("*") == 1
    allowed = {line[1:] for line in text if line.startswith("!")}
    assert allowed == {"pyproject.toml", "README.md", "LICENSE", "remediator", "infra/sql",
                       "infra/airflow/config/airflow_local_settings.py",
                       "examples/quickstart-standalone/conf"}
    for name in allowed:
        assert (ROOT / name).exists()


def test_the_quickstart_names_commands_that_exist():
    doc = (ROOT / "docs" / "quickstart.md").read_text()
    for command in ("doctor", "report --days 1", "pause --reason", "resume"):
        assert f"remediator {command}" in doc


QSS = ROOT / "examples" / "quickstart-standalone"


def test_the_standalone_dags_are_valid_python_and_their_declarations_name_real_tasks():
    tree = ast.parse((QSS / "dags" / "standalone_demo.py").read_text())
    names = {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
             and isinstance(n.value, str)}
    names |= {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
    jobs = cli.load_outputs(QSS / "job_outputs.yaml")
    assert jobs
    for j in jobs:
        assert j["workflow_id"] in names, j
        assert j["task_id"] in names, j
        assert j["scheduler"] == "airflow:standalone-demo"
    declared = {j["task_id"] for j in jobs}
    assert not {"slow_job", "stuck_job"} & declared      # left out on purpose: held by default


def test_the_standalone_compose_file_limits_every_container_and_binds_to_localhost():
    compose = yaml.safe_load((QSS / "docker-compose.yml").read_text())
    for name, svc in compose["services"].items():
        assert svc.get("mem_limit") and svc.get("cpus"), f"{name} has no resource limit"
        for port in svc.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), f"{name} publishes {port} to everyone"
    env = compose["services"]["airflow"]["environment"]
    assert env["REMEDIATOR_SCHEDULER"] == "airflow:standalone-demo"
    assert env["REMEDIATOR_POLICY"].startswith("${REMEDIATOR_POLICY:-observe}")
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
