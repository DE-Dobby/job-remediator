"""Exception -> fix in the graph: loading a catalog, linking a failure to its exception,
asking for the known fixes, and the coverage per project. Needs a Postgres (see
test_ledger_db.py)."""
import json

import pytest

from remediator import cli
from remediator.graph import exceptions
from tests.test_flow_db import DSN, db  # noqa: F401  (the fixture)
from tests.test_graph_db import _at

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")


def row(project, ident, our_type, rerun, provenance="codex-reviewed", confidence="medium",
        review="agreed", url=""):
    return {"project": project, "id": ident, "our_type": our_type, "rerun": rerun,
            "provenance": provenance, "confidence": confidence, "review": review,
            "evidence_url": url}


CATALOG = [
    row("iceberg-java", "CommitFailedException", "commit_conflict", "as_is"),
    row("pyiceberg", "CommitFailedException", "commit_conflict", "as_is",
        url="https://example.org/pyiceberg/exceptions.py"),
    row("spark-error-conditions", "KRYO_BUFFER_OVERFLOW", "serializer_buffer", "with_change"),
    row("spark-error-conditions", "DIVIDE_BY_ZERO", "non_resource", "no", confidence="high"),
    row("pyiceberg", "ServiceUnavailableError", "commit_state_unknown", "depends"),
    row("kubernetes-reasons", "CrashLoopBackOff", "", "depends", confidence="low",
        review="needs-evidence", provenance="needs-evidence"),
]


def _fixes(db, ident, project):
    return db["q"](f"""SELECT f.action, f.knob, f.direction, f.delay_s, f.retryable,
                              f.rerun_safety, f.provenance
                       FROM exception_fix f JOIN exception_ref r USING (exception_id)
                       WHERE r.identifier = '{ident}' AND r.project = '{project}'
                       ORDER BY f.fix_id""")


def test_a_row_becomes_an_exception_with_the_fixes_its_types_rules_give(db):
    exceptions.load(db["conn"], CATALOG)
    assert _fixes(db, "KRYO_BUFFER_OVERFLOW", "spark-error-conditions") == [
        ("adjust", "conf.spark.kryoserializer.buffer.max", "up", None, "yes", "conditional",
         "codex-reviewed")]
    assert _fixes(db, "CommitFailedException", "iceberg-java") == [
        ("retry_after", "", None, 240, "yes", "conditional", "codex-reviewed")]
    # a deterministic error: only a human's fix
    assert _fixes(db, "DIVIDE_BY_ZERO", "spark-error-conditions") == [
        ("escalate", "", None, None, "no", "n/a", "codex-reviewed")]
    # an unknown outcome: escalate, and a re-run is marked unsafe, never safe
    assert _fixes(db, "ServiceUnavailableError", "pyiceberg") == [
        ("escalate", "", None, None, "depends", "unsafe", "codex-reviewed")]


def test_no_fix_ever_says_a_rerun_is_safe(db):
    exceptions.load(db["conn"], CATALOG)
    assert db["q"]("SELECT DISTINCT rerun_safety FROM exception_fix ORDER BY 1") == [
        ("conditional",), ("n/a",), ("unsafe",)]


def test_loading_twice_changes_nothing_and_a_changed_row_is_updated(db):
    first = exceptions.load(db["conn"], CATALOG)
    exceptions.load(db["conn"], CATALOG)
    assert db["q"]("SELECT count(*) FROM exception_ref") == [(len(CATALOG),)]
    assert db["q"]("SELECT count(*) FROM exception_fix") == [(first["fixes"],)]
    exceptions.load(db["conn"], [row("pyiceberg", "ServiceUnavailableError",
                                     "commit_state_unknown", "no", review="adopted")])
    assert db["q"]("SELECT rerun, review FROM exception_ref WHERE identifier = "
                   "'ServiceUnavailableError'") == [("no", "adopted")]


def test_a_failure_is_linked_to_its_exception_at_judgment_time(db, capsys):
    exceptions.load(db["conn"], CATALOG)
    _, d = db["play"]("writer", "r1", {1: "commit_conflict"}, failed_at=_at(3))
    # the Spark job's Java name is the Iceberg one, not PyIceberg's
    assert db["q"]("""SELECT r.project, r.identifier FROM failure_exception l
                      JOIN exception_ref r USING (exception_id)""") == [
        ("iceberg-java", "CommitFailedException")]
    assert cli.main(["graph", "ask", "fixes", "--failure", str(d.failure_id)]) == 0
    out = capsys.readouterr().out
    assert "pyiceberg" not in out and "CommitFailedException" in out
    assert "retry_after after 240s" in out and "re-run safety conditional" in out
    assert cli.main(["graph", "ask", "fixes", "--failure", str(d.failure_id), "--json"]) == 0
    got = json.loads(capsys.readouterr().out)
    assert got[0]["fixes"][0]["provenance"] == "codex-reviewed"


def test_a_failure_with_no_catalogued_exception_says_so(db, capsys):
    _, d = db["play"]("writer", "r1", {1: "commit_conflict"}, failed_at=_at(3))   # nothing loaded
    assert cli.main(["graph", "ask", "fixes", "--failure", str(d.failure_id)]) == 0
    assert "no catalogued exception" in capsys.readouterr().out


def test_ask_fixes_by_exception_name_and_project(db, capsys):
    exceptions.load(db["conn"], CATALOG)
    assert cli.main(["graph", "ask", "fixes", "--exception", "CommitFailedException",
                     "--project", "pyiceberg"]) == 0
    out = capsys.readouterr().out
    assert "pyiceberg" in out and "iceberg-java" not in out
    assert "https://example.org/pyiceberg/exceptions.py" in out


def test_coverage_separates_concrete_fixes_from_escalation(db):
    exceptions.load(db["conn"], CATALOG)
    cov = {(c["project"]): c for c in exceptions.coverage(db["conn"])}
    py = cov["pyiceberg"]
    assert (py["exceptions"], py["with_a_concrete_fix"], py["escalate_only"]) == (2, 1, 1)
    k8s = cov["kubernetes-reasons"]
    # an entry with no kind and a 'depends' answer still has a (human's) fix: escalate
    assert (k8s["exceptions"], k8s["with_a_concrete_fix"], k8s["escalate_only"]) == (1, 0, 1)
    assert "pyiceberg" in exceptions.render_coverage(list(cov.values()))


def test_the_exception_nodes_are_in_the_generic_views(db):
    exceptions.load(db["conn"], CATALOG)
    types = dict(db["q"]("SELECT node_type, count(*) FROM graph_node "
                         "WHERE node_type IN ('Exception', 'Fix', 'Evidence') GROUP BY 1"))
    assert types["Exception"] == len(CATALOG) and types["Fix"] >= 5 and types["Evidence"] == 2
    assert db["q"]("SELECT count(*) FROM graph_edge WHERE rel = 'has_fix'")[0][0] >= 5
    assert db["q"]("SELECT count(*) FROM graph_edge WHERE rel = 'evidenced_by'") == [(2,)]


def test_a_spark_message_that_names_a_setting_is_a_source_backed_fix(db, tmp_path):
    spark = tmp_path / "spark"
    spark.mkdir()
    (spark / "error-conditions.json").write_text(json.dumps({
        "KRYO_BUFFER_OVERFLOW": {"message": ["Kryo failed. Increase \"spark.kryoserializer.buffer.max\"."],
                                 "sqlState": "54006"}}))
    exceptions.load(db["conn"], CATALOG[2:3], spark_dir=str(tmp_path),
                    spark_anchors={"kryo-buffer-overflow"})
    assert db["q"]("SELECT sqlstate FROM exception_ref") == [("54006",)]
    # the message names the very setting the type's rule already moves: that fix is now backed
    assert _fixes(db, "KRYO_BUFFER_OVERFLOW", "spark-error-conditions") == [
        ("adjust", "conf.spark.kryoserializer.buffer.max", "up", None, "yes", "conditional",
         "source-backed")]
    assert ("adjust", "conf.spark.kryoserializer.buffer.max", "up", None, "yes", "conditional",
            "source-backed") in _fixes(db, "KRYO_BUFFER_OVERFLOW", "spark-error-conditions")
    assert db["q"]("SELECT url, relation, supports_fix FROM exception_evidence "
                   "WHERE kind = 'docs' AND relation = 'documents_fix'") == [
        ("https://spark.apache.org/docs/latest/sql-error-conditions.html#kryo-buffer-overflow",
         "documents_fix", True)]


def test_corpus_items_become_counts_and_urls_only(db, tmp_path):
    exceptions.load(db["conn"], CATALOG)
    rows = [{"source": "stackoverflow", "id": f"so-{i}", "url": f"https://stackoverflow.com/q/{i}",
             "license": "CC BY-SA", "created": 1000 + i, "title": "t",
             "body_html": "<pre><code>org.apache.spark.SparkException: Kryo serialization failed: "
                          "Buffer overflow KRYO_BUFFER_OVERFLOW</code></pre>",
             "answer_html": "<p>Set spark.kryoserializer.buffer.max to 512m</p>"}
            for i in range(5)]
    (tmp_path / "so.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    got = exceptions.attach_corpus(db["conn"], str(tmp_path))
    assert got["stackoverflow"] == 5 and got["supports_fix"] == 3      # three URLs kept per source
    assert db["q"]("SELECT source, n FROM exception_occurrence") == [("stackoverflow", 5)]
    fix = _fixes(db, "KRYO_BUFFER_OVERFLOW", "spark-error-conditions")
    assert fix[0][-1] == "source-backed"
    urls = db["q"]("SELECT url FROM exception_evidence WHERE kind = 'so'")
    assert len(urls) == 3 and all(u[0].startswith("https://stackoverflow.com/q/") for u in urls)


def test_fixes_of_keeps_only_what_the_rerun_answer_allows():
    rules = {"commit_conflict": [{"action": "retry_after", "knob": "", "direction": None,
                                  "delay_s": 240}],
             "heap": [{"action": "adjust", "knob": "executor.memory", "direction": "up",
                       "delay_s": None}],
             "non_resource": [{"action": "escalate", "knob": "", "direction": None,
                               "delay_s": None}]}
    one = exceptions.fixes_of
    assert [f["action"] for f in one({"our_type": "heap", "rerun": "no"}, rules)] == []
    assert [f["action"] for f in one({"our_type": "heap", "rerun": "with_change"}, rules)] == ["adjust"]
    assert [f["action"] for f in one({"our_type": "commit_conflict", "rerun": "with_change"}, rules)] == []
    got = one({"our_type": "commit_conflict", "rerun": "depends"}, rules)
    assert (got[0]["action"], got[0]["retryable"], got[0]["rerun_safety"]) == (
        "retry_after", "depends", "conditional")
    assert [f["action"] for f in one({"our_type": "", "rerun": "depends"}, rules)] == ["escalate"]
    assert [f["rerun_safety"] for f in one({"our_type": "non_resource", "rerun": "no"}, rules)] == ["n/a"]
