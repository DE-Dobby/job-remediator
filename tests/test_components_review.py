"""The second reader's review of the component catalog (components_review.csv) and of the
first catalog's unsure rows (catalog_unsure.csv): every unsafe entry is conservative now, every
entry nobody could settle escalates, and the reader's URLs reach the graph. The graph load
needs a Postgres (see test_ledger_db.py)."""
import csv
import json
import os

import pytest

from remediator.graph import exceptions
from remediator.public_eval import components
from tests.test_flow_db import DSN, db  # noqa: F401

HERE = os.path.dirname(components.__file__)
FIX = os.path.join(os.path.dirname(__file__), "fixtures", "rules.json")


def _csv(name):
    with open(os.path.join(HERE, name), encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


ACTION = {}
for _r in json.load(open(FIX))["rules"]:
    ACTION.setdefault(_r["error_code"], _r["action"])
COMPONENTS = {(r["project"], r["id"]): r for r in _csv("catalog_components.csv")}
REVIEW = _csv("components_review.csv")
UNSAFE = [r for r in REVIEW if r["severity"] == "unsafe"]
UNSURE = [r for r in REVIEW if r["decision"] == "needs-evidence"]


def _ident(r):
    return f"{r['project']}:{r['id']}"


def test_the_review_counts_are_the_readers():
    assert len(UNSAFE) == 41 and len(UNSURE) == 55
    assert len([r for r in REVIEW if r["severity"] not in ("unsafe", "unsure")]) == 32
    assert {_ident(r) for r in REVIEW if r["decision"] == "rejected"} == {
        "postgresql-sqlstate:23505 unique_violation",
        "psycopg:psycopg.errors.UniqueViolation", "docker:exit status 125"}


@pytest.mark.parametrize("r", UNSAFE, ids=_ident)
def test_an_unsafe_entry_is_no_longer_a_plain_rerun(r):
    row = COMPONENTS[(r["project"], r["id"])]
    assert row["rerun"] in ("no", "depends"), row
    assert row["provenance"] == "codex-reviewed" and row["review"] in ("adopted", "rejected")
    assert row["evidence_url"] == r["evidence_url"] and row["evidence_url"].startswith("https://")
    if r["expect"] == "escalate":
        assert ACTION.get(row["our_type"] or "unknown", "escalate") == "escalate", row


@pytest.mark.parametrize("r", UNSURE, ids=_ident)
def test_an_unsure_entry_is_needs_evidence_and_escalates(r):
    row = COMPONENTS[(r["project"], r["id"])]
    assert row["provenance"] == "needs-evidence" and row["review"] == "needs-evidence"
    assert row["rerun"] in ("no", "depends")
    assert ACTION.get(row["our_type"] or "unknown", "escalate") not in ("retry", "retry_after"), row


def test_the_reader_is_not_adopted_where_it_is_looser():
    # the order of strictness: no, depends, with_change, as_is
    rank = {"no": 0, "depends": 1, "with_change": 2, "as_is": 3}
    from remediator.public_eval import components as c
    before = {(e[0], e[1]): e[3] for e in c.E}
    for r in REVIEW:
        if r["decision"] == "adopted" and (r["project"], r["id"]) in before:
            assert rank[r["rerun"]] <= rank[before[(r["project"], r["id"])]], r


def test_the_unsure_rows_of_the_first_catalog_are_needs_evidence_and_never_a_plain_rerun():
    unsure = _csv("catalog_unsure.csv")
    assert len(unsure) == 125
    rows = {(r["project"], r["id"]): r for r in _csv("catalog_map.csv")}
    for u in unsure:
        r = rows[(u["project"], u["id"])]
        assert r["review"] == "needs-evidence" and r["provenance"] == "needs-evidence", r
        assert r["rerun"] in ("no", "depends"), r


def test_the_safety_count_of_the_components_only_went_down():
    s = components.safety(list(COMPONENTS.values()))
    assert s["entries"] == 408      # 346 reviewed + 62 the reader listed as missing
    assert s["stop_but_type_reruns"] <= 8 and s["plain_rerun_allowed"] <= 15


@pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
def test_the_readers_urls_reach_evidence_nodes_and_unsure_entries_only_escalate(db):
    exceptions.load_all(db["conn"])
    q = db["q"]
    url = q("""SELECT e.url FROM exception_evidence e JOIN exception_ref r USING (exception_id)
               WHERE r.project = 'polaris-rest' AND r.identifier = 'HTTP 503 ServiceUnavailableException'""")
    assert url and "IcebergExceptionMapper" in url[0][0]
    assert q("""SELECT r.provenance, r.review FROM exception_ref r
                WHERE r.project = 'seaweedfs-s3' AND r.identifier = 'ServiceUnavailable'""") == [
        ("codex-reviewed", "adopted")]
    bad = q("""SELECT r.project, r.identifier FROM exception_ref r JOIN exception_fix f USING (exception_id)
               WHERE r.provenance = 'needs-evidence' AND f.action <> 'escalate'""")
    assert bad == []
    assert q("""SELECT count(*) FROM exception_ref r JOIN exception_fix f USING (exception_id)
                WHERE r.provenance = 'needs-evidence' AND f.retryable = 'yes'""")[0][0] == 0


@pytest.mark.parametrize("cls", ["org.apache.iceberg.exceptions.ServiceUnavailableException",
                                 "org.apache.iceberg.exceptions.ServiceFailureException"])
def test_a_catalog_5xx_from_a_spark_job_may_be_a_commit_that_landed(cls):
    """The second reader's top issue: a 503 on a REST catalog is not 'nothing happened'."""
    from remediator.public_eval import judge
    got = judge.judge(f"{cls}: Service unavailable")
    assert got["error_code"] == "commit_state_unknown" and got["allow"] is False


ADDED = [r for r in COMPONENTS.values() if r["review"] == "added-from-review"]


def test_the_entries_the_reader_listed_as_missing_are_there_and_conservative():
    assert len(ADDED) == 62
    ids = {(r["project"], r["id"]) for r in ADDED}
    for want in [("postgresql-sqlstate", "08007 transaction_resolution_unknown"),
                 ("postgresql-sqlstate", "40003 statement_completion_unknown"),
                 ("starrocks-mysql", "StarRocks 1203 ERR_TOO_MANY_USER_CONNECTIONS"),
                 ("starrocks-mysql", "StarRocks 5024 ERR_TIMEOUT"),
                 ("starrocks-mysql", "StarRocks 5074 ERROR_REFRESH_EXTERNAL_TABLE_FAILED"),
                 ("polaris-rest", "HTTP 408 TimeoutException"),
                 ("lance", "CommitStatusUnknownError"),
                 ("keycloak-oidc", "invalid_grant: Offline session not active")]:
        assert want in ids, want
    for r in ADDED:
        assert r["provenance"] == "codex-reviewed" and r["evidence_url"].startswith("https://"), r
        assert r["rerun"] in ("no", "depends"), r
        assert ACTION.get(r["our_type"] or "unknown", "escalate") == "escalate", r


def test_an_unknown_outcome_commit_is_never_a_rerun():
    for key in [("postgresql-sqlstate", "08007 transaction_resolution_unknown"),
                ("postgresql-sqlstate", "40003 statement_completion_unknown"),
                ("psycopg", "psycopg.errors.TransactionResolutionUnknown"),
                ("lance", "CommitStatusUnknownError")]:
        r = COMPONENTS[key]
        assert (r["our_type"], r["rerun"]) == ("commit_state_unknown", "no"), r
