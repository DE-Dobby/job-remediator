"""Offline diagnosis of one attempt, with no deployment settings or services."""
import io
import json
import os
import socket
import subprocess
import sys
from pathlib import Path

import psycopg2
import pytest

from remediator import cli, diagnose, spark_conf, spark_submit

EXAMPLES = Path(__file__).parents[1] / "examples" / "diagnose"


@pytest.mark.parametrize("line, expected_code", [
    ("FileNotFoundError: no such file or directory", "source_missing"),
    ("stage=ingest\nMissing partition", "source_missing"),
    ("cat: orders.csv: Permission denied", "permission_denied"),
    ('ERROR: column "total" does not exist', "column_missing"),
    ("ERROR: invalid input syntax for type integer", "type_mismatch"),
    ("HTTPError: 503 Server Error", "http_server_error"),
    ("ModuleNotFoundError: No module named x", "dependency_missing"),
    ("unrecognized failure", "unknown"),
])
def test_diagnosis(line, expected_code):
    result = diagnose.analyze(line.encode())
    assert result["error_code"] == expected_code
    if expected_code != "unknown":
        assert result["evidence"]


def test_examples():
    for name, code, stage in [("ingest", "source_missing", "ingestion"),
                              ("transform", "column_missing", "SQL transformation or binding"),
                              ("load", "connection_lost", "load")]:
        result = diagnose.read(EXAMPLES / f"{name}.log")
        assert (result["error_code"], result["stage"]) == (code, stage)
    assert "duplicate" in result["checks"][0]


def test_cli_offline(monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        pytest.fail("external access")

    for module, name in [(socket, "socket"), (psycopg2, "connect"),
                         (spark_submit, "_defaults"), (spark_submit, "read_properties"),
                         (spark_conf, "standalone"), (spark_conf, "event_log"),
                         (spark_conf, "event_log_progress"), (spark_conf, "history")]:
        monkeypatch.setattr(module, name, forbidden)
    data = (EXAMPLES / "failed.log").read_bytes().replace(
        b"--master", b"--properties-file forbidden --master")
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(data)))
    assert cli.main(["diagnose", "-", "--compare", str(EXAMPLES / "previous.log"), "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["failed"]["error_code"] == "driver"
    assert report["new_signals"] == ["JVM memory error"]
    assert report["comparison"] == {k: "changed" for k in (
        "input_size", "input_rows", "spark.driver.memory", "spark.sql.shuffle.partitions")}
    assert "driver.memory" in report["failed"]["checks"][-1]
    assert "unknown" in report["rerun"]


def test_no_invented_deltas():
    old = diagnose.analyze(b"input_rows=10 input_size=1 GiB")
    new = diagnose.analyze(b"input_rows=0 input_rows=2 input_size=1 GB --executor-memory 2g")
    assert diagnose.compare(old, new) == {"input_rows": "multiple values",
                                          "input_size": "different units",
                                          "spark.executor.memory": "missing value"}
    assert diagnose.analyze(b"input_size=5 widgets input_rows=2.5")["measurements"] == {}


@pytest.mark.parametrize("flags", [[], ["--json"]])
def test_no_raw_values_or_paths(flags, tmp_path, capsys):
    path = tmp_path / "SENSITIVE"
    args = ["diagnose", str(path), *flags]
    assert cli.main(args) == 2
    assert "SENSITIVE" not in capsys.readouterr().err
    path.write_text("password=SENSITIVE\n[SENSITIVE_CODE] user@example.org\n"
                    "java.lang.SENSITIVEException: jdbc:postgresql://user:SENSITIVE@db\n"
                    "Caused by: ConnectionResetError: account SENSITIVE\nstage=load\n")
    assert cli.main(args) == 0
    out = capsys.readouterr()
    assert "SENSITIVE" not in out.out + out.err and "example.org" not in out.out
    assert "duplicate" in out.out and "exception chain" in out.out


@pytest.mark.parametrize("data", [b"  ", b"a" * (diagnose.MAX_BYTES + 1),
                                  b"a" * 8193, b"x\n" * 20001])
def test_refuse_incomplete_input(data, tmp_path, capsys):
    path = tmp_path / "bad"
    path.write_bytes(data)
    assert cli.main(["diagnose", str(path), "--json"]) == 2
    assert json.loads(capsys.readouterr().err)["error"]


def test_stdin_once(capsys):
    assert cli.main(["diagnose", "-", "--compare", "-"]) == 2
    assert "stdin" in capsys.readouterr().err


def test_unrecognized_option_is_not_echoed(capsys):
    with pytest.raises(SystemExit):
        cli.main(["diagnose", "-", "--SENSITIVE"])
    assert "SENSITIVE" not in capsys.readouterr().err


def test_human_comparison(capsys):
    assert cli.main(["diagnose", str(EXAMPLES / "failed.log"),
                     "--compare", str(EXAMPLES / "previous.log")]) == 0
    out = capsys.readouterr().out
    assert "320 MiB -> 960 MiB" in out and "safety is unknown" in out


def test_standalone_diagnosis_ignores_invalid_deployment_settings():
    result = subprocess.run(
        [sys.executable, "-m", "remediator.cli", "diagnose", "-", "--json"],
        env={**os.environ, "REMEDIATOR_DB_PORT": "INVALID_SENTINEL"},
        input="FileNotFoundError: orders.csv", text=True, capture_output=True,
    )
    assert "INVALID_SENTINEL" not in result.stdout + result.stderr
    assert result.returncode == 0
    assert json.loads(result.stdout)["failed"]["error_code"] == "source_missing"
