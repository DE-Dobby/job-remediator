"""The graph against a real Postgres: lineage written at judgment time, the six questions,
and what they change. Skipped unless REMEDIATOR_TEST_DSN is set (see test_ledger_db.py).

The jobs are the commit_conflict, source_missing and catalog_unavailable fixtures with the
parts the graph reads added to their evidence: a plan, a catalog and an object store in the
Spark conf, the node of a pod. Nothing is declared by hand unless a test says so.
"""
import datetime
import json

import pytest

from remediator import core, jobtypes, ledger
from remediator.core import RunIdentity
from remediator.graph import lineage, queries
from tests.conftest import FakeJev, FixtureJobType
from tests.test_flow_db import DSN, db  # noqa: F401  (the fixture)

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
UTC = datetime.timezone.utc


@pytest.fixture(autouse=True)
def _an_operator_who_waits_for_late_input(db):
    """The shipped rule escalates a missing input path (a typo looks the same as a late
    upstream). These tests are about the graph's reading of a late upstream, which only
    matters where the operator has set the rule back to wait."""
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE remediation_rules SET action = 'retry_after', delay_s = 600 "
                    "WHERE error_code = 'source_missing'")
    db["conn"].commit()


def _at(minutes_ago: float) -> str:
    t = datetime.datetime.now(UTC) - datetime.timedelta(minutes=minutes_ago)
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def shaped(writes=(), reads=(), catalog="lake", node=None, endpoint="http://minio:9000"):
    """An evidence mutator: what the plan shows, and the catalog, store and node used."""
    def mutate(ev):
        ev["history"]["sql_writes"] = [list(w) for w in writes]
        ev["history"]["sql_reads"] = [list(r) for r in reads]
        conf = ev["config"].setdefault("conf", {})
        conf[f"spark.sql.catalog.{catalog}"] = "org.apache.iceberg.spark.SparkCatalog"
        conf[f"spark.sql.catalog.{catalog}.uri"] = "https://user:secret@polaris:8181/api/catalog"
        conf["spark.hadoop.fs.s3a.endpoint"] = endpoint
        if node:
            ev["driver"]["node"] = node
    return mutate


def table(name):
    return ("iceberg_table", f"lake.sales.{name}")


def rows(db, sql, *params):
    return db["q"](sql, *params)


# ---------------------------------------------------------------- lineage

def test_a_failure_writes_its_lineage_with_the_time_it_was_learned(db):
    db["play"]("writer_a", "r1", {1: "commit_conflict"}, failed_at=_at(5),
               mutate=shaped(writes=[table("orders")], reads=[table("raw")], node="worker-1"))
    assert rows(db, """SELECT d.identifier, o.source, o.observed_at IS NOT NULL
                       FROM job_output o JOIN dataset d USING (dataset_id)""") == [
        ("lake.sales.orders", "plan", True)]
    assert rows(db, """SELECT d.identifier, i.source FROM job_input i
                       JOIN dataset d USING (dataset_id)""") == [("lake.sales.raw", "plan")]
    assert rows(db, "SELECT kind, name FROM infra ORDER BY 1, 2") == [
        ("catalog", "lake@polaris:8181"), ("k8s_node", "worker-1"),
        ("object_store", "minio:9000")]            # the unused catalog of the fixture is not
    assert rows(db, """SELECT x.kind, ai.role FROM attempt_infra ai JOIN infra x USING (infra_id)
                       ORDER BY 1""") == [("catalog", "catalog"), ("k8s_node", "node"),
                                         ("object_store", "object_store")]
    assert rows(db, """SELECT d.identifier, x.kind, di.relation FROM dataset_infra di
                       JOIN dataset d USING (dataset_id) JOIN infra x USING (infra_id)
                       ORDER BY 1, 2""") == [
        ("lake.sales.orders", "catalog", "registered_in"),
        ("lake.sales.orders", "object_store", "stored_in"),
        ("lake.sales.raw", "catalog", "registered_in"),
        ("lake.sales.raw", "object_store", "stored_in")]
    blob = json.dumps(rows(db, "SELECT name FROM infra"))
    assert "secret" not in blob and "user" not in blob          # no credentials are kept


def test_judging_twice_records_the_lineage_once(db):
    play = lambda: db["play"]("writer_a", "r1", {1: "commit_conflict"}, failed_at=_at(5),  # noqa: E731
                              mutate=shaped(writes=[table("orders")]))
    play()
    core.judge(RunIdentity("writer_a", "r1", 1, scheduler="test"), log=lambda m: None)
    assert rows(db, "SELECT count(*) FROM job_output")[0][0] == 1
    assert rows(db, "SELECT count(*) FROM attempt_infra")[0][0] == 2     # catalog, store


def test_a_write_found_from_evidence_does_not_change_rerun_safety(db):
    """Only a person's declaration says a re-run is safe: a plan that shows a write does not."""
    db["play"]("writer_a", "r1", {1: "commit_conflict"}, failed_at=_at(5),
               mutate=shaped(writes=[table("orders")]))
    job_id = rows(db, "SELECT job_id FROM job")[0][0]
    now = ledger.now(db["conn"])
    assert ledger.rerun_safety(db["conn"], job_id, now) == {"declared": False,
                                                           "rerun_safe": "unknown"}
    assert ledger.job_outputs(db["conn"], job_id, now) == []
    assert rows(db, "SELECT count(*) FROM job_output WHERE source = 'declared'") == [(0,)]


def test_the_scheduler_dependencies_and_assets_are_recorded(db):
    db["play"]("transform", "r1", {1: "path_not_found"}, failed_at=_at(5), workflow_id="daily",
               task_id="transform", upstream=("extract",), inlets=("s3://lake/raw/orders",),
               outlets=("s3://lake/clean/orders",))
    assert rows(db, """SELECT j.job_name, u.job_name, d.source FROM job_dependency d
                       JOIN job j ON j.job_id = d.job_id JOIN job u ON u.job_id = d.upstream_job_id""") == [
        ("transform", "extract", "dag")]
    # A job in another DAG that produces the Asset becomes an upstream by the Asset.
    db["play"]("loader", "r1", {1: "path_not_found"}, failed_at=_at(4), workflow_id="ingest",
               task_id="loader", outlets=("s3://lake/raw/orders",))
    db["play"]("transform", "r2", {1: "path_not_found"}, failed_at=_at(3), workflow_id="daily",
               task_id="transform", inlets=("s3://lake/raw/orders",))
    assert rows(db, """SELECT j.job_name, u.job_name, d.source FROM job_dependency d
                       JOIN job j ON j.job_id = d.job_id JOIN job u ON u.job_id = d.upstream_job_id
                       ORDER BY 3, 2""") == [("transform", "loader", "asset"),
                                             ("transform", "extract", "dag")]


# ---------------------------------------------------------------- Q1

def _conflict(db, job, minutes_ago, jev=None, table_name="orders"):
    return db["play"](job, "r1", {1: "commit_conflict"}, jev=jev, failed_at=_at(minutes_ago),
                      mutate=shaped(writes=[table(table_name)]))[1]


def test_q1_finds_other_writers_that_lost_a_commit_just_before_without_any_declaration(db):
    _conflict(db, "writer_a", 6)
    _conflict(db, "writer_b", 3)
    d3 = _conflict(db, "writer_c", 1)
    assert d3.incident_id is not None and d3.alert is False
    fid = d3.failure_id
    now = ledger.now(db["conn"])
    q1 = queries.q1_same_table_conflicts(db["conn"], fid, now, 600)
    assert q1["known_targets"] and q1["writers"] == 2
    assert [f["job"] for f in q1["failures"]] == ["writer_a", "writer_b"]
    assert {f["dataset"] for f in q1["failures"]} == {"lake.sales.orders"}
    # Q5: it is a member of one incident of three
    assert [(i["error_code"], i["members"], i["alerted"]) for i in
            queries.q5_incidents(db["conn"], fid)] == [("commit_conflict", 3, True)]


def test_q1_reads_only_what_was_known_when_the_judgment_was_made(db):
    _conflict(db, "writer_a", 6)
    before = ledger.now(db["conn"])
    _conflict(db, "writer_b", 3)
    fid_b = rows(db, "SELECT failure_id FROM failures WHERE job_name = 'writer_b'")[0][0]
    assert queries.q1_same_table_conflicts(db["conn"], fid_b, ledger.now(db["conn"]), 600)[
        "writers"] == 1
    # As of a moment before writer_b was even stored, nothing about it is known: the edge
    # of writer_a was, but writer_b's own write target was observed later.
    assert queries.q1_same_table_conflicts(db["conn"], fid_b, before, 600) == {
        "known_targets": False, "failures": [], "writers": 0}


def test_two_tables_do_not_make_one_incident(db):
    _conflict(db, "writer_a", 6, table_name="orders")
    d = _conflict(db, "writer_b", 3, table_name="events")
    assert d.incident_id is None


# ---------------------------------------------------------------- Q2

def _run_job(db, job, run_key, script, **kw):
    return db["play"](job, run_key, script, **kw)


def test_q2_an_upstream_that_failed_for_the_same_run_turns_a_rerun_into_an_escalation(db):
    interval = {"interval_start": "2026-12-17T00:00:00+00:00",
                "interval_end": "2026-12-18T00:00:00+00:00"}
    # The feeder fails for good, in its own DAG, for the same interval.
    _, up = _run_job(db, "feeder", "scheduled__17", {1: "commit_state_unknown"},
                     failed_at=_at(20), workflow_id="ingest", task_id="feeder",
                     mutate=shaped(writes=[table("raw")]), **interval)
    assert up.action == "escalate"
    # The consumer reads that table and cannot find its input.
    _, d = _run_job(db, "consumer", "scheduled__17", {1: "path_not_found"}, failed_at=_at(2),
                    workflow_id="daily", task_id="consumer",
                    mutate=shaped(reads=[table("raw")]), **interval)
    assert d.action == "escalate"
    assert "the upstream job feeder failed for the same data interval" in d.reason
    assert d.retry is False
    q2 = queries.q2_upstream(db["conn"], d.failure_id, ledger.now(db["conn"]))
    assert [(u["job"], u["via"], u["state"]) for u in q2["upstream"]] == [
        ("feeder", "dataset", "failed")]
    assert rows(db, """SELECT upstream_state, via, confidence, method FROM failure_propagation""") == [
        ("failed", "dataset", 0.9, "rule")]
    assert rows(db, "SELECT d.action FROM decision d JOIN failures f USING (failure_id) "
                    "WHERE f.job_name = 'consumer'") == [("escalate",)]


def test_q2_an_upstream_that_has_not_run_yet_only_adds_a_note_the_rule_still_waits(db):
    interval = {"interval_start": "2026-12-17T00:00:00+00:00",
                "interval_end": "2026-12-18T00:00:00+00:00"}
    # The feeder is known to write the table, but has no run for this interval.
    ledger.sync_outputs(db["conn"], [{"scheduler": "test", "workflow_id": "ingest",
                                      "task_id": "feeder", "job": "feeder", "outputs": [
        {"kind": "iceberg_table", "identifier": "lake.sales.raw", "rerun_safe": "yes"}]}])
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    _, d = _run_job(db, "consumer", "scheduled__17", {1: "path_not_found"}, failed_at=_at(2),
                    workflow_id="daily", task_id="consumer",
                    mutate=shaped(reads=[table("raw")]), **interval)
    assert d.action == "retry_after" and d.retry
    assert "upstream job feeder has no run for this interval yet" in d.reason
    assert rows(db, "SELECT upstream_state, confidence FROM failure_propagation") == [
        ("missing", 0.5)]


def test_q2_an_upstream_that_succeeded_changes_nothing(db):
    interval = {"interval_start": "2026-12-17T00:00:00+00:00",
                "interval_end": "2026-12-18T00:00:00+00:00"}
    _run_job(db, "feeder", "scheduled__17", {1: None}, workflow_id="ingest", task_id="feeder",
             **interval)
    ledger.sync_outputs(db["conn"], [{"scheduler": "test", "workflow_id": "ingest",
                                      "task_id": "feeder", "job": "feeder", "outputs": [
        {"kind": "iceberg_table", "identifier": "lake.sales.raw", "rerun_safe": "yes"}]}])
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    _, d = _run_job(db, "consumer", "scheduled__17", {1: "path_not_found"}, failed_at=_at(2),
                    workflow_id="daily", task_id="consumer",
                    mutate=shaped(reads=[table("raw")]), **interval)
    assert d.action == "retry_after" and "upstream" not in d.reason
    assert rows(db, "SELECT count(*) FROM failure_propagation") == [(0,)]


def test_q2_a_dag_dependency_uses_the_same_run(db):
    _run_job(db, "extract", "scheduled__17", {1: "commit_state_unknown"}, failed_at=_at(10),
             workflow_id="daily", task_id="extract")
    _, d = _run_job(db, "transform", "scheduled__17", {1: "path_not_found"}, failed_at=_at(2),
                    workflow_id="daily", task_id="transform", upstream=("extract",))
    assert d.action == "escalate" and "same run" in d.reason
    # Another run of the same DAG is not the upstream of this one.
    _, d2 = _run_job(db, "transform", "scheduled__18", {1: "path_not_found"}, failed_at=_at(1),
                     workflow_id="daily", task_id="transform", upstream=("extract",))
    assert d2.action == "retry_after"
    assert queries.q2_upstream(db["conn"], d2.failure_id, ledger.now(db["conn"]))[
        "worst"] == "missing"


def test_the_graph_never_turns_an_escalation_into_a_rerun(db):
    """commit_state_unknown escalates by its rule; whatever the graph holds, it still does."""
    _, d = _conflict_like(db)
    assert d.action == "escalate"


def _conflict_like(db):
    return db["play"]("writer_a", "r1", {1: "commit_state_unknown"}, failed_at=_at(5),
                      mutate=shaped(writes=[table("orders")], node="worker-1"))


# ---------------------------------------------------------------- Q3

def test_q3_a_catalog_outage_is_one_incident_and_the_jobs_wait_instead_of_retrying_at_once(db):
    from remediator import config
    out = []
    for i, job in enumerate(("job_a", "job_b", "job_c", "job_d")):
        out.append(db["play"](job, "r1", {1: "catalog_unavailable"}, failed_at=_at(8 - i),
                              mutate=shaped(writes=[table(f"t{i}")]))[1])
    assert [d.incident_id for d in out] == [None, 1, 1, 1]
    assert [d.alert for d in out] == [True, False, False, False]
    q3 = queries.q3_shared_infra(db["conn"], out[3].failure_id, ledger.now(db["conn"]), 600)
    by_kind = {i["kind"]: i for i in q3}
    assert by_kind["catalog"]["same_error_jobs"] == 3 and by_kind["catalog"]["users_known"] == 4
    assert rows(db, "SELECT resource_key, status FROM incident") == [
        ("infra:catalog:lake@polaris:8181", "suspected")]
    assert rows(db, "SELECT count(*) FROM incident_member") == [(4,)]
    # The first has no peer yet and is retried as the rule says. Every later one waits: the
    # same re-run, later, spread, and inside the bound.
    assert [d.action for d in out] == ["retry", "retry_after", "retry_after", "retry_after"]
    lo, hi = config.GRAPH_WAIT_S, config.GRAPH_WAIT_S + config.GRAPH_WAIT_JITTER_S
    assert all(lo <= d.delay_s <= hi for d in out[1:]) and out[0].delay_s is None
    assert all(d.retry for d in out)
    assert "catalog lake@polaris:8181 is failing for" in out[1].reason
    assert "waiting for it instead of re-running at once" in out[3].reason
    assert rows(db, "SELECT action FROM decision ORDER BY decision_id") == [
        ("retry",), ("retry_after",), ("retry_after",), ("retry_after",)]
    # The candidate Jev would score is the one that was decided.
    assert rows(db, """SELECT c.kind, c.delay_s FROM decision d
                       JOIN candidate c USING (candidate_id) WHERE d.decision_id = 4""") == [
        ("retry_after", out[3].delay_s)]
    assert len({d.delay_s for d in out[1:]}) > 1          # spread, not one second for all


def test_the_wait_is_the_same_when_the_failure_is_judged_again(db):
    for i, job in enumerate(("job_a", "job_b")):
        d = db["play"](job, "r1", {1: "catalog_unavailable"}, failed_at=_at(5 - i),
                       mutate=shaped(writes=[table(f"t{i}")]))[1]
    again = core.judge(RunIdentity("job_b", "r1", 1, scheduler="test"), log=lambda m: None)
    assert (again.action, again.delay_s, again.decision_id) == (d.action, d.delay_s, d.decision_id)


def test_an_outage_never_makes_an_unsafe_rerun_safe(db):
    """A job declared rerun_safe=no is held by the rule path as before; waiting does not
    turn that into a re-run."""
    ledger.sync_outputs(db["conn"], [{"scheduler": "test", "workflow_id": "", "task_id": "job_b",
                                      "job": "job_b", "outputs": [
        {"kind": "iceberg_table", "identifier": "lake.sales.t1", "write_mode": "append",
         "rerun_safe": "no"}]}])
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    db["play"]("job_a", "r1", {1: "catalog_unavailable"}, failed_at=_at(5),
               mutate=shaped(writes=[table("t0")]))
    d = db["play"]("job_b", "r1", {1: "catalog_unavailable"}, failed_at=_at(3),
                   mutate=shaped(writes=[table("t1")]))[1]
    assert d.incident_id is not None            # grouped all the same
    assert d.action == "escalate" and d.retry is False
    assert "re-run refused: an output of this job is declared rerun_safe=no" in d.reason


def test_an_upstream_that_is_late_makes_an_immediate_rerun_wait(db, monkeypatch):
    from remediator import config
    monkeypatch.setattr(config, "UPSTREAM_ERRORS", ("catalog_unavailable",))
    interval = {"interval_start": "2026-12-17T00:00:00+00:00",
                "interval_end": "2026-12-18T00:00:00+00:00"}
    ledger.sync_outputs(db["conn"], [{"scheduler": "test", "workflow_id": "ingest",
                                      "task_id": "feeder", "job": "feeder", "outputs": [
        {"kind": "iceberg_table", "identifier": "lake.sales.raw", "rerun_safe": "yes"}]}])
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    d = db["play"]("consumer", "r1", {1: "catalog_unavailable"}, failed_at=_at(2),
                   workflow_id="daily", task_id="consumer",
                   mutate=shaped(reads=[table("raw")]), **interval)[1]
    assert d.action == "retry_after" and d.retry
    assert config.GRAPH_WAIT_S <= d.delay_s <= config.GRAPH_WAIT_S + config.GRAPH_WAIT_JITTER_S
    assert "upstream job feeder has no run for this interval yet" in d.reason


def test_q3_an_unrelated_error_on_the_same_catalog_is_not_grouped(db):
    db["play"]("job_a", "r1", {1: "catalog_unavailable"}, failed_at=_at(5),
               mutate=shaped(writes=[table("a")]))
    d = db["play"]("job_b", "r1", {1: "skew_agg"}, failed_at=_at(3),
                   mutate=shaped(writes=[table("b")]))[1]
    assert d.incident_id is None


def test_q3_a_failure_outside_the_window_is_not_grouped(db):
    db["play"]("job_a", "r1", {1: "catalog_unavailable"}, failed_at=_at(120),
               mutate=shaped(writes=[table("a")]))
    d = db["play"]("job_b", "r1", {1: "catalog_unavailable"}, failed_at=_at(1),
                   mutate=shaped(writes=[table("b")]))[1]
    assert d.incident_id is None


# ---------------------------------------------------------------- Q4, Q6

def test_q4_and_q6_count_what_followed_for_neighbours_and_find_lookalikes(db):
    declared = [{"scheduler": "test", "workflow_id": "", "task_id": j, "job": j,
                 "external_writes": "none", "outputs": [{"kind": "iceberg_table", "identifier": "lake.sales.orders",
                              "write_mode": "merge", "rerun_safe": "yes"}]}
                for j in ("writer_a", "writer_b", "writer_c")]
    ledger.sync_outputs(db["conn"], declared)
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    # writer_a's retry_after is followed by success; writer_b's by another failure
    db["play"]("writer_a", "r1", {1: "commit_conflict", 2: None}, failed_at=_at(30))
    db["play"]("writer_b", "r1", {1: "commit_conflict", 2: "commit_conflict"}, failed_at=_at(25))
    d = db["play"]("writer_c", "r1", {1: "commit_conflict"}, failed_at=_at(1))[1]
    now = ledger.now(db["conn"])
    q4 = queries.q4_track_record(db["conn"], d.failure_id, now, "reproduction")
    assert q4["neighbour_jobs"] == 2
    assert q4["neighbours"]["retry_after"] == {"succeeded": 1, "failed_same": 1, "failed_other": 0}
    assert q4["job"] == {} and q4["overall"] == q4["neighbours"]
    q6 = queries.q6_similar(db["conn"], d.failure_id, now)
    assert "exception=CommitFailedException" in q6["signature"]
    assert {s["job"] for s in q6["similar"]} == {"writer_a", "writer_b"}
    assert {s["outcome"] for s in q6["similar"]} >= {"succeeded", "failed_same"}
    # As of before the others' outcomes were known, nothing followed anything yet.
    assert queries.q4_track_record(db["conn"], d.failure_id, _then(db), "reproduction")[
        "neighbours"] == {}


def _then(db):
    return datetime.datetime(2026, 1, 1, tzinfo=UTC)


# ---------------------------------------------------------------- generic views

def test_the_generic_views_show_the_same_graph(db):
    d = _conflict(db, "writer_a", 5)
    nodes = {t: n for t, n in rows(db, "SELECT node_type, count(*) FROM graph_node GROUP BY 1")}
    for kind in ("Job", "Run", "Attempt", "Failure", "Signal", "Dataset", "Infra", "Cause",
                 "Candidate", "Decision", "Outcome"):
        assert nodes.get(kind, 0) >= 1, kind
    edges = {r: n for r, n in rows(db, "SELECT rel, count(*) FROM graph_edge GROUP BY 1")}
    for rel in ("has_run", "has_attempt", "failed_with", "has_signal", "classified_as", "writes",
                "registered_in", "stored_in", "occurred_on", "has_candidate", "decided",
                "chose", "resulted_in"):
        assert edges.get(rel, 0) >= 1, rel
    # no edge points at a node that is not there
    assert rows(db, """SELECT count(*) FROM graph_edge e
                       WHERE NOT EXISTS (SELECT 1 FROM graph_node n WHERE n.node_id = e.src)
                          OR NOT EXISTS (SELECT 1 FROM graph_node n WHERE n.node_id = e.dst)""") == [(0,)]
    assert d.failure_id


# ---------------------------------------------------------------- OpenLineage, Iceberg

def test_openlineage_events_become_reads_and_writes(db):
    db["play"]("transform", "r1", {1: "skew_agg"}, failed_at=_at(5), workflow_id="daily",
               task_id="transform")
    events = lineage.load_openlineage(json.dumps([
        {"eventType": "COMPLETE", "eventTime": "2026-12-17T01:00:00Z",
         "job": {"namespace": "airflow", "name": "daily.transform"},
         "inputs": [{"namespace": "s3://lake", "name": "raw/orders"},
                    {"namespace": "iceberg", "name": "lake.sales.events"}],
         "outputs": [{"namespace": "postgres://db:5432", "name": "public.orders_out"}]},
        {"eventType": "START", "job": {"namespace": "airflow", "name": "other.unknown"},
         "inputs": [], "outputs": []}]))
    got = lineage.ingest_openlineage(db["conn"], events)
    assert got == {"events": 2, "matched": 1, "unmatched": 1, "writes": 1, "reads": 2}
    assert rows(db, """SELECT d.kind, d.identifier, o.source FROM job_output o
                       JOIN dataset d USING (dataset_id)""") == [
        ("jdbc_table", "public.orders_out", "openlineage")]
    assert rows(db, """SELECT d.kind, d.identifier FROM job_input i
                       JOIN dataset d USING (dataset_id) ORDER BY 2""") == [
        ("iceberg_table", "lake.sales.events"), ("path", "s3://lake/raw/orders")]
    assert lineage.ingest_openlineage(db["conn"], events)["writes"] == 0        # again: nothing new


def test_openlineage_loads_json_lines_and_a_single_event():
    one = {"job": {"name": "a.b"}}
    assert lineage.load_openlineage(json.dumps(one)) == [one]
    assert lineage.load_openlineage(json.dumps(one) + "\n" + json.dumps(one) + "\n") == [one, one]
    assert lineage.load_openlineage("  ") == []


def test_iceberg_snapshot_summaries_name_the_writer_of_a_failed_attempt(db):
    def mutate(ev):
        ev["spark_app_id"] = "spark-abc123"
    db["play"]("writer_a", "r1", {1: "commit_conflict"}, failed_at=_at(5), mutate=mutate)
    got = lineage.record_snapshot_writers(db["conn"], "lake.sales.orders", [
        {"timestamp_ms": 1_766_000_000_000, "summary": {"spark.app.id": "spark-abc123"}},
        {"timestamp_ms": 1_766_000_100_000, "summary": {"spark.app.id": "spark-other"}},
        {"timestamp_ms": 1_766_000_200_000, "summary": {}}])
    assert got == {"snapshots": 3, "matched": 1, "writes": 1}
    assert rows(db, "SELECT source FROM job_output") == [("iceberg",)]


# ---------------------------------------------------------------- Jev, with graph context

class Names:
    """What a model must never be sent: the jobs', tables', hosts' and nodes' names."""

    SECRETS = ("writer_a", "writer_b", "lake.sales", "orders", "polaris", "minio", "worker-1",
               "secret", "scheduled__")


def test_jev_gets_graph_facts_as_categories_and_never_a_name(db):
    fake = FakeJev(0.7)
    _conflict(db, "writer_a", 6)
    _conflict(db, "writer_b", 3, jev=fake)
    assert fake.states, "the failure was scored"
    for state in fake.states:
        assert state["graph"]["other_writers_of_same_table_failed_just_before"] == "1"
        assert set(state["graph"]) >= {"upstream_job_for_same_interval", "outage_widespread"}
        sent = json.dumps(state)
        for name in Names.SECRETS:
            assert name not in sent, name
    assert rows(db, "SELECT DISTINCT prompt_version FROM judgment") == [("v2-graph",)]
    stored = rows(db, "SELECT context FROM judgment LIMIT 1")[0][0]
    assert stored["graph"]["similar_failures_before"] in ("none", "1", "2_to_3", "more_than_3")


def test_a_jev_that_times_out_leaves_the_rule_and_the_graph_intact(db):
    from remediator import jev
    fake = FakeJev(jev.Answer(jev.TIMEOUT))
    d = _conflict(db, "writer_a", 3, jev=fake)
    assert d.action == "retry_after"       # the rule's answer; Jev changed nothing
    assert rows(db, "SELECT status, score FROM judgment") == [("timeout", None)]
    assert rows(db, "SELECT count(*) FROM job_output") == [(1,)]


def test_the_graph_can_be_turned_off(db, monkeypatch):
    from remediator import config
    monkeypatch.setattr(config, "GRAPH", "off")
    fake = FakeJev(0.7)
    _conflict(db, "writer_a", 3, jev=fake)
    assert rows(db, "SELECT count(*) FROM job_output") == [(0,)]
    assert "graph" not in fake.states[0]
    assert rows(db, "SELECT DISTINCT prompt_version FROM judgment") == [("v2",)]
