"""Fixtures shared by the tests. No cluster and no database are needed.

tests/fixtures/<job>.json   collector output for one failed run of each
                            failure-reproduction job, in the shape
                            jobtypes/spark/collector.collect() returns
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
