"""The catalog of the other open-source components: the CSV is what components.py writes, every
row is pinned and has a page, and the safety rules of the module hold. The graph load needs a
Postgres (see test_ledger_db.py)."""
import csv
import os

import pytest

from remediator.graph import exceptions
from remediator.public_eval import components
from tests.test_flow_db import DSN, db  # noqa: F401

HERE = os.path.join(os.path.dirname(components.__file__), "catalog_components.csv")


def _rows():
    with open(HERE, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_the_csv_is_what_the_module_writes_for_its_hand_written_part():
    ours = {(r["project"], r["id"]) for r in components.rows(None)}
    assert ours <= {(r["project"], r["id"]) for r in _rows()}


def test_every_row_is_pinned_and_has_a_page_and_a_known_provenance():
    for r in _rows():
        assert r["version"], r
        assert r["evidence_url"].startswith("https://"), r
        assert r["provenance"] in ("codex-reviewed", "needs-evidence"), r
        assert r["rerun"] in ("as_is", "with_change", "no", "depends"), r
        assert (r["provenance"] == "needs-evidence") == (r["confidence"] == "low"), r


def test_a_plain_rerun_is_only_allowed_where_the_request_was_refused_before_it_ran():
    ok = {"s3_slowdown", "catalog_throttled", "service_unreachable", "auth_expired",
          "commit_conflict", "catalog_unavailable"}
    for r in _rows():
        if r["rerun"] == "as_is":
            assert r["our_type"] in ok, r
    # a broken connection or an unknown commit is never a plain re-run
    for r in _rows():
        if r["our_type"] in ("connection_lost", "commit_state_unknown"):
            assert r["rerun"] in ("no", "depends"), r


def test_no_5xx_of_seaweedfs_is_a_plain_rerun_except_its_documented_throttles():
    for r in _rows():
        if r["project"] == "seaweedfs-s3" and r["rerun"] == "as_is":
            assert r["id"] in ("SlowDown", "ServiceUnavailable", "ExpiredToken"), r


def test_the_catalog_has_none_of_the_words_the_owner_keeps_out_of_the_repository():
    """The words are not in the repository: REMEDIATOR_FORBIDDEN_WORDS (comma separated) or an
    untracked .forbidden-words file (one per line). Skipped when neither is set."""
    words = [w.strip().lower() for w in os.environ.get("REMEDIATOR_FORBIDDEN_WORDS", "").split(",")]
    local = os.path.join(os.path.dirname(HERE), "..", "..", ".forbidden-words")
    if os.path.exists(local):
        words += [w.strip().lower() for w in open(local, encoding="utf-8")]
    words = [w for w in words if w]
    if not words:
        pytest.skip("no forbidden words configured")
    text = open(HERE, encoding="utf-8").read().lower()
    for word in words:
        assert word not in text


@pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
def test_the_components_load_into_the_graph_and_each_has_a_fix(db):
    out = exceptions.load_all(db["conn"])
    cov = {(c["project"], c["version"]): c for c in exceptions.coverage(db["conn"])}
    assert ("seaweedfs-s3", "4.54") in cov
    assert ("postgresql-sqlstate", "16.4") in cov
    assert all(c["no_fix"] == 0 for c in cov.values()), [k for k, c in cov.items() if c["no_fix"]]
    assert out["catalog"]
