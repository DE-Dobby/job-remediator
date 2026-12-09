"""Fixtures shared by the tests. No cluster and no database are needed.

tests/fixtures/<job>.json   collector output for one failed run of each
                            failure-reproduction job (JOBS), in the shape
                            jobtypes/spark/collector.collect() returns
tests/fixtures/<type>.json  the same shape for the failure types detected by name
                            (NAMED). These were not captured from a cluster: each was
                            built by running collector.collect() over hand-written pod
                            objects and driver log text, the log following the cited
                            source's message format
tests/fixtures/rules.json   error_types.retryable and remediation_rules, a copy of
                            infra/sql/02-ops-seed.sql in the shape rules.load() returns
"""
import copy
import json
import pathlib

import pytest

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
JOBS = ("udf_oom_killed", "udf_pyspark_memory", "jdbc_single_partition",
        "skew_agg", "ansi_error", "driver_broadcast")
# fixture -> (error_code, failure_mode, the rule's action)
NAMED = {
    "commit_conflict": ("commit_conflict", "commit_failed", "retry"),
    "commit_state_unknown": ("commit_state_unknown", "commit_state_unknown", "escalate"),
    "s3_slowdown": ("s3_slowdown", "throttled_503", "retry_after"),
    "auth_expired": ("auth_expired", "rest_401", "retry"),
    "catalog_unavailable": ("catalog_unavailable", "rest_io", "retry"),
    "network_unknown_host": ("network_transient", "unknown_host", "retry"),
    "path_not_found": ("source_missing", "path_not_found", "retry_after"),
    "schema_mismatch": ("data_format", "schema_mismatch", "escalate"),
    "class_not_found": ("dependency_missing", "class_not_found", "escalate"),
    "python_module_not_found": ("dependency_missing", "python_import", "escalate"),
    "image_pull_backoff": ("image_pull", "driver_image", "escalate"),
    "driver_unschedulable": ("pod_unschedulable", "driver_pending", "escalate"),
    "quota_exceeded": ("quota_exceeded", "submission", "retry_after"),
    "executor_evicted": ("pod_evicted", "executor_evicted", "retry"),
}


def _load(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text())


@pytest.fixture
def evidence():
    """Return a loader: evidence('skew_agg') -> a fresh copy of that job's evidence."""
    return lambda job: copy.deepcopy(_load(job))


@pytest.fixture
def healthy(evidence):
    """Evidence with every failure signal cleared, to build variants from."""
    ev = evidence("ansi_error")
    log = ev["log"]
    log.update(error_classes=[], error_class=None, error_text=None, exceptions=[],
               non_resource_class=None, non_resource_exception=None, first_error="")
    ev["history"].update(failed_stages=[], sql_ops=[], sql_has_python=False)
    return ev


@pytest.fixture(scope="session")
def ruleset():
    """Return (retryable, rules) lookup by error_code, as rules.load() would."""
    data = _load("rules")

    def lookup(error_code: str):
        return (data["retryable"].get(error_code),
                [r for r in data["rules"] if r["error_code"] == error_code])
    return lookup
