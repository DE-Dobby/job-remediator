import json
import multiprocessing
import time
from dataclasses import replace

import pytest

from examples.recovery_testing import example
from remediator.recovery_testing import Snapshot, check_recovery


@pytest.mark.parametrize("store", ["sqlite", "csv"])
def test_safe(store):
    report = check_recovery(example(store))
    report.assert_passed()
    assert len(report.cases) == 8
    assert json.loads(json.dumps(report.as_dict()))["passed"]
    assert report.cases[2].interrupted.rows == ()
    assert report.cases[4].interrupted == report.expected


@pytest.mark.parametrize("store, defect, case, reason", [
    ("csv", "rewrite", "repeat", "writes=2, expected=1"),
    ("csv", "append", "repeat", "duplicate keys=2"),
    ("sqlite", "split", "after_commit", "duplicate keys=2"),
    ("sqlite", "drop", "normal", "missing=1"),
    ("csv", "swap", "normal", "missing=2"),
])
def test_corrupt(store, defect, case, reason):
    report = check_recovery(example(store, defect))
    with pytest.raises(AssertionError, match=reason):
        report.assert_passed()
    assert any(reason in err for item in report.cases if item.name == case for err in item.errors)


def silent(root, scope, rows, observer):
    example().run(root, scope, rows, lambda point: None)


def unknown(root, scope):
    return None


def hang(root, scope):
    time.sleep(30)


def reject(snapshot):
    return False


@pytest.mark.parametrize("changes, reason", [
    (dict(run=silent), "fault point not reached"),
    (dict(read=unknown), "unknown consumer state"),
    (dict(invariant=reject), "consumer invariant failed"),
    (dict(expected=Snapshot(example().expected.rows, 2)), "writes=1, expected=2"),
])
def test_inconclusive_or_invalid(changes, reason):
    with pytest.raises(AssertionError, match=reason):
        check_recovery(replace(example(), **changes)).assert_passed()


def test_timeout_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    existing = set(multiprocessing.active_children())
    result = check_recovery(replace(example(), initialize=hang), timeout=0.2)
    assert all("timeout" in case.errors[0] for case in result.cases)
    assert set(multiprocessing.active_children()) <= existing
    assert not list(tmp_path.iterdir())


def test_require_oracle():
    with pytest.raises(ValueError, match="Independent"):
        check_recovery(replace(example(), expected=Snapshot(())))
    with pytest.raises(ValueError, match="positive publication"):
        check_recovery(replace(example(), expected=Snapshot(example().expected.rows, 0)))
