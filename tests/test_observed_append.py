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
