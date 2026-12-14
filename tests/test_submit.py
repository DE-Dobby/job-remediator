"""faults/submit.py: syncing the job code into the cluster."""
from __future__ import annotations

import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "faults"))

import submit  # noqa: E402


def _fake_kubectl(monkeypatch, apply_errors: list[str]) -> list[tuple]:
    """Answer submit.kubectl; each apply fails with the next of `apply_errors`, then
    succeeds. Returns the list the calls are recorded in."""
    calls: list[tuple] = []

    def kubectl(*args, check=True, stdin=None):
        calls.append(args)
        if args[0] == "apply" and apply_errors:
            raise SystemExit(f"kubectl apply -f - failed:\n{apply_errors.pop(0)}")
        return "rendered"

    monkeypatch.setattr(submit, "kubectl", kubectl)
    return calls


def test_sync_applies_again_when_another_submit_created_the_configmap_first(monkeypatch):
    calls = _fake_kubectl(monkeypatch, [
        'Error from server (AlreadyExists): error when creating "STDIN": '
        'configmaps "spark-jobs" already exists'])
    submit.sync_jobs_configmap()
    assert [c[0] for c in calls] == ["-n", "apply", "apply"]


def test_sync_does_not_hide_any_other_apply_failure(monkeypatch):
    calls = _fake_kubectl(monkeypatch, ["Unable to connect to the server"])
    with pytest.raises(SystemExit, match="Unable to connect"):
        submit.sync_jobs_configmap()
    assert [c[0] for c in calls] == ["-n", "apply"]
