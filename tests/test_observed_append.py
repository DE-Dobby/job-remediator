"""Fail closed on stale or contradictory Spark and Iceberg evidence."""

import json
from types import SimpleNamespace

import pytest

from remediator import verification as v


@pytest.fixture
def observed(tmp_path):
    app = "local-1234567890123"
    proof = {
        "request": "r1",
        "app": app,
        "expected_rows": None,
        "rc": 0,
        "contract": {"target": "checks.sales.export"},
        "baseline": {"uuid": "t", "snapshot": 1, "sequence": 1, "total": "7", "files": "1"},
    }
    start = {
        "app": app,
        "target": "checks.sales.export",
        "request": "r1",
        "token": "d" * 64,
        "version": "v1",
    }
    props = {
        "spark.app.id": app,
        "jr-observation": start["token"],
        "jr-request": "r1",
        "jr-input": "v1",
        "total-records": "7",
        "total-data-files": "1",
    }
    snap = SimpleNamespace(
        parent_snapshot_id=1,
        summary=SimpleNamespace(
            operation=SimpleNamespace(value="append"), additional_properties=props
        ),
    )
    table = SimpleNamespace(
        current_snapshot=lambda: snap,
        metadata=SimpleNamespace(table_uuid="t", current_snapshot_id=2, last_sequence_number=2),
    )
    path = tmp_path / "evidence"

    def read(events):
        path.write_text("\n".join(json.dumps(e) for e in events))
        v.collect_observation(proof, path, {app})
        return v.presence(table, proof)

    return read, start, props, table


def test_unchanged_totals_need_final_observation(observed):
    read, start, _props, _ = observed
    assert read([start, dict(start, rows=0)]) == "complete"


@pytest.mark.parametrize(
    "fault",
    [
        "no_events",
        "unfinished",
        "wrong_request",
        "wrong_target",
        "other_app",
        "two_writes",
        "changed",
        "boolean",
        "positive",
        "no_snapshot",
        "other_table",
    ],
)
def test_no_zero_from_unrelated_or_incomplete_events(observed, fault):
    read, start, _props, table = observed
    if fault == "wrong_request":
        start["request"] = "previous"
    if fault == "wrong_target":
        start["target"] = "checks.other.export"
    if fault == "other_app":
        start["app"] = "local-1111111111111"
    if fault == "other_table":
        table.metadata.table_uuid = "replaced"
    if fault == "no_snapshot":
        table.metadata.current_snapshot_id = 1
        table.metadata.last_sequence_number = 1
    end = dict(start, rows=0)
    if fault == "changed":
        end["version"] = "next"
    if fault == "boolean":
        end["rows"] = False
    if fault == "positive":
        end["rows"] = 1
    events = {"no_events": [], "unfinished": [start], "two_writes": [start, end, start, end]}.get(
        fault, [start, end]
    )
    assert read(events) != "complete"


@pytest.mark.parametrize(
    "key,value",
    [
        ("jr-input", "v0"),
        ("jr-observation", "a" * 64),
        ("jr-observation", None),
        ("jr-request", None),
        ("app-id", "other"),
        ("total-records", "0"),
        ("total-records", None),
        ("total-data-files", None),
        ("added-data-files", "1"),
        ("added-records", "1"),
        ("deleted-records", "1"),
        ("total-data-files", "2"),
    ],
)
def test_snapshot_contradictions_hold(observed, key, value):
    read, start, props, _ = observed
    if value is None:
        props.pop(key)
    else:
        props[key] = value
    assert read([start, dict(start, rows=0)]) != "complete"


@pytest.mark.parametrize("mode,code", [("normal", 0), ("exit", 17), ("error", 1)])
def test_driver_matches_direct_python(tmp_path, mode, code):
    """Exercise the installed-file style launcher without a Spark dependency."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    from remediator import observed_append

    # Only the imports and methods touched during hook installation are needed.
    launcher = tmp_path / "launcher.py"
    launcher.write_bytes(Path(observed_append.__file__).read_bytes())
    sql = tmp_path / "pyspark" / "sql"
    sql.mkdir(parents=True)
    (sql.parent / "__init__.py").touch()
    (sql / "__init__.py").write_text("Observation = functions = None")
    (sql / "readwriter.py").write_text(
        "class DataFrameWriterV2:\n    append = option = options = None\n"
    )
    driver = tmp_path / "jobs space" / "driver.py"
    driver.parent.mkdir()
    driver.with_name("neighbor.py").write_text("value = 7")
    driver.with_name("data.txt").write_text("nearby")
    driver.write_text("""
import atexit, json, os, sys
from pathlib import Path
import neighbor

MARKER = neighbor.value
source = Path(__file__)
def report():
    import __main__
    print(json.dumps([__name__, __main__.MARKER, str(source), sys.argv,
                      source.with_name("data.txt").read_text()]), flush=True)

report()
os.chdir(source.resolve().parent)
report()
atexit.register(report)
if sys.argv[1] == "exit":
    raise SystemExit(17)
if sys.argv[1] == "error":
    raise RuntimeError("driver failure")
""")
    args = [mode, "한 글", "", "--", "x=y"]
    env = dict(os.environ, PYTHONPATH=str(tmp_path), JR_REQUEST="test", JR_OBSERVATION_TARGET="lake.db.t",
               JR_OBSERVATION_FILE=str(tmp_path / "events"))
    # Spark absolutizes the primary resource, but leaves subsequent args alone.
    for command in ([driver], [launcher, driver.relative_to(tmp_path)]):
        result = subprocess.run(
            [sys.executable, *command, *args], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=15,
        )
        assert result.returncode == code, result.stderr
        assert ("RuntimeError: driver failure" in result.stderr) == (mode == "error")
        assert [json.loads(line) for line in result.stdout.splitlines()] == [
            ["__main__", 7, str(driver), [str(driver), *args], "nearby"]
        ] * 3
