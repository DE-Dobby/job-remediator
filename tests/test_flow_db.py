"""The whole flow (core + the real ledger.py) against a real Postgres.

test_core.py and test_shadow.py play the same flows on an in-memory ledger; this file
checks that the SQL behind it agrees. Skipped unless REMEDIATOR_TEST_DSN is set (see
test_ledger_db.py).
"""
import dataclasses
import json
import os
import pathlib
import uuid

import pytest

from remediator import core, jobtypes, ledger
from remediator.core import RunIdentity
from tests.conftest import FakeJev, FixtureJobType

DSN = os.environ.get("REMEDIATOR_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
SQL = pathlib.Path(__file__).resolve().parent.parent / "infra" / "sql"
PARTITIONS = "conf.spark.sql.shuffle.partitions"


@pytest.fixture
def db(monkeypatch, evidence):
    """A migrated, seeded schema that core's own connections land in."""
    import psycopg2
    schema = f"t_{uuid.uuid4().hex[:12]}"
    connect = lambda: psycopg2.connect(DSN, options=f"-c search_path={schema}")
    admin = psycopg2.connect(DSN)
    with admin.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema}")
        for f in ("01-ops-schema.sql", "03-ops-migrate-seams.sql", "04-ops-migrate-actions.sql",
                  "05-ops-migrate-ontology.sql", "06-ops-migrate-resource-incidents.sql",
                  "07-ops-migrate-recurrence.sql", "08-ops-migrate-rerun-safety.sql",
                  "09-ops-migrate-rerun-evidence.sql", "10-ops-migrate-relative-steps.sql",
                  "11-ops-migrate-judge-queue.sql", "12-ops-migrate-advice.sql",
                  "13-ops-migrate-model.sql", "14-ops-migrate-graph.sql", "15-ops-migrate-llm-judge.sql",
                  "16-ops-migrate-conservative-rules.sql", "17-ops-migrate-exception-fixes.sql", "18-ops-migrate-learning.sql", "19-ops-migrate-fall-through.sql",
                  "02-ops-seed.sql"):
            cur.execute((SQL / f).read_text())
    admin.commit()
    opened = []
    monkeypatch.setattr(ledger, "connect", lambda: opened.append(connect()) or opened[-1])
    log = []

    def play(job, run_key, script, jev=None, failed_at=None, mutate=None, **identity):
        jt = FixtureJobType(evidence, script, failed_at=failed_at, mutate=mutate)
        monkeypatch.setattr(jobtypes, "get", lambda name: jt)
        submitted, decision = [], None
        for attempt in sorted(script):
            run = RunIdentity(job, run_key, attempt, **{"scheduler": "test", **identity})
            settings = core.overrides_for(run, log=log.append)
            jt.submit(run, settings)
            submitted.append(settings)
            ok = script[attempt] is None
            core.record_attempt(run, settings, ok, log=log.append)
            if ok:
                return submitted, None
            decision = core.judge(run, log=log.append, jev_client=jev)
            if not decision.retry:
                break
        return submitted, decision

    def q(sql, *params):
        with admin.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        admin.commit()
        return rows

    yield {"play": play, "q": q, "log": log, "conn": admin, "opened": opened}
    admin.rollback()
    with admin.cursor() as cur:
        cur.execute(f"DROP SCHEMA {schema} CASCADE")
    admin.commit()
    admin.close()


def test_adjust_then_success(db):
    submitted, d = db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    assert submitted == [{}, {PARTITIONS: "200"}] and d is None
    assert db["q"]("""SELECT a.try_number, a.state, a.settings, a.decision_id, a.unit_name,
                             a.core_hours IS NOT NULL
                      FROM attempt a ORDER BY a.try_number""") == [
        (1, "FAILED", {}, None, "partitions_8-monday-t1", True),
        (2, "COMPLETED", {PARTITIONS: "200"}, 1, "partitions_8-monday-t2", True)]
    assert db["q"]("""SELECT d.action, d.decided_by, d.mode, d.error_code, d.classifier_ver,
                             o.status, o.env, c.kind, c.to_value, c.eligible
                      FROM decision d JOIN outcome o USING (decision_id)
                      JOIN candidate c ON c.candidate_id = d.candidate_id""") == [
        ("adjust", "rule", "shadow", "skew_partition", "test", "succeeded", "reproduction",
         "adjust", "200", True)]
    assert db["q"]("SELECT decision, attempt_id IS NOT NULL FROM failures") == [("adjust", True)]
    submitted, _ = db["play"]("partitions_8", "tuesday", {1: None})
    assert submitted == [{PARTITIONS: "200"}]                    # verified by monday's run


def test_observe_records_the_decision_and_writes_no_override(db, monkeypatch, evidence):
    """Record only: the same failure judge() answers with an override leaves none."""
    jt = FixtureJobType(evidence, {1: "partitions_8"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("partitions_8", "watched", 1, scheduler="test")
    jt.submit(run, {})
    assert core.observe(run, log=db["log"].append) is None
    assert core.observe(run, log=db["log"].append) is None          # again: nothing new
    assert db["q"]("""SELECT d.action, d.mode, c.to_value, o.status
                      FROM decision d JOIN outcome o USING (decision_id)
                      JOIN candidate c ON c.candidate_id = d.candidate_id""") == [
        ("adjust", "observe", "200", "pending")]
    assert db["q"]("SELECT count(*) FROM job_overrides") == [(0,)]
    assert db["q"]("SELECT count(*) FROM judgment") == [(0,)]
    assert core.overrides_for(dataclasses.replace(run, attempt=2), log=db["log"].append) == {}


def test_a_failure_recurring_across_runs_is_escalated_and_alerts_once(db, monkeypatch, evidence):
    """catalog_unavailable is re-run as-is. The fourth run in a row is escalated, the
    job's own incident carries it, and the fifth does not alert again."""
    got = []
    for n in range(5):
        jt = FixtureJobType(evidence, {1: "catalog_unavailable"})
        monkeypatch.setattr(jobtypes, "get", lambda name, jt=jt: jt)
        run = RunIdentity("loader", f"run{n}", 1, scheduler="test")
        jt.submit(run, {})
        got.append(core.judge(run, log=db["log"].append, jev_client=None))
    assert [d.action for d in got] == ["retry"] * 3 + ["escalate"] * 2
    assert "recurring across runs: 3 earlier run(s)" in got[3].reason
    assert [d.alert for d in got] == [True, True, True, True, False]
    assert db["q"]("""SELECT i.resource_key LIKE 'job:%%', i.escalated_failure_id,
                             (SELECT count(*) FROM incident_member m
                              WHERE m.incident_id = i.incident_id)
                      FROM incident i""") == [(True, got[3].failure_id, 5)]
    assert db["q"]("SELECT status, count(*) FROM outcome GROUP BY 1 ORDER BY 1") == [
        ("not_run", 2), ("pending", 3)]


def test_judging_twice_changes_nothing(db):
    _, first = db["play"]("partitions_8", "r1", {1: "partitions_8"})
    counts = "SELECT (SELECT count(*) FROM failures), (SELECT count(*) FROM decision), " \
             "(SELECT count(*) FROM job_overrides), (SELECT count(*) FROM candidate)"
    before = db["q"](counts)
    again = core.judge(RunIdentity("partitions_8", "r1", 1, scheduler="test"), log=lambda m: None)
    assert again == first and db["q"](counts) == before == [(1, 1, 1, 1)]
    assert db["q"]("SELECT status FROM outcome") == [("pending",)]


def test_retry_chain_outcomes_and_caps(db):
    _, d = db["play"]("orders", "r1", {1: "commit_conflict", 2: "commit_conflict", 3: "s3_slowdown"})
    assert (d.action, d.reason) == ("escalate", "reached the maximum of 3 attempts")
    assert db["q"]("""SELECT d.action, o.status, d.candidate_id IS NOT NULL
                      FROM decision d JOIN outcome o USING (decision_id)
                      ORDER BY d.decision_id""") == [
        ("retry_after", "failed_same", True), ("retry_after", "failed_other", True),
        ("escalate", "not_run", False)]
    assert db["q"]("SELECT try_number, decision_id FROM attempt ORDER BY 1") == [
        (1, None), (2, 1), (3, 2)]


def test_commit_conflict_group_and_shadow_scores(db):
    writers = [{"scheduler": "test", "workflow_id": "", "task_id": j, "job": j,
                "outputs": [{"kind": "iceberg_table", "identifier": "lake.sales.orders",
                             "write_mode": "merge", "rerun_safe": "yes"}]}
               for j in ("writer_a", "writer_b", "writer_c")]
    assert ledger.sync_outputs(db["conn"], writers)["opened"] == 3
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    fake = FakeJev(lambda state: 0.9 if "waiting 120 s" in state["candidate"]["action"] else 0.4)
    out = [db["play"](job, "r1", {1: "commit_conflict"}, jev=fake, failed_at=at)[1]
           for job, at in (("writer_a", "2026-11-20T03:00:00Z"), ("writer_b", "2026-11-20T03:04:00Z"),
                           ("writer_c", "2026-11-20T03:08:00Z"))]
    assert [(d.action, d.incident_id, d.alert) for d in out] == [
        ("retry_after", None, True), ("retry_after", 1, True), ("retry_after", 1, False)]
    assert db["q"]("SELECT status, (SELECT count(*) FROM incident_member) FROM incident") == [
        ("suspected", 3)]
    assert sum("ALERT incident 1" in line for line in db["log"]) == 1
    # Two candidates per failure, both scored (outputs declared safe), the rule decided.
    assert db["q"]("""SELECT c.position, c.kind, c.delay_s, c.eligible, j.judge, j.judge_version,
                             j.prompt_version, j.status, round(j.score::numeric, 2)::float8,
                             j.policy_id IS NOT NULL, j.context->'candidate'->>'kind',
                             j.context->'track_record'->>'this_exact_change_on_this_job'
                      FROM candidate c JOIN judgment j USING (candidate_id)
                      WHERE c.failure_id = 2 ORDER BY c.position""") == [
        (1, "retry_after", out[1].delay_s, True, "jev", "jev-fake", "v2-graph", "ok", 0.4, True,
         "retry_after", "never tried"),
        (2, "retry_after", 120, True, "jev", "jev-fake", "v2-graph", "ok", 0.9, True, "retry_after",
         "never tried")]
    assert db["q"]("SELECT count(*) FROM judgment") == [(6,)]
    assert db["q"]("SELECT DISTINCT decided_by, action, suggestion_id FROM decision") == [
        ("rule", "retry_after", None)]
    assert fake.states[2]["failure"]["other_jobs_failing_on_same_table"] == 1
    assert db["q"]("SELECT count(*) FROM signals WHERE key = 'exception=CommitFailedException'") == [(3,)]


def test_a_job_declared_unsafe_is_not_rerun_unless_nothing_was_written(db):
    """The declaration through the real sync, the gate through core.judge, the reason in
    the columns `make failures` reads."""
    assert ledger.sync_outputs(db["conn"], [
        {"scheduler": "test", "workflow_id": "", "task_id": "appender", "job": "appender",
         "outputs": [{"kind": "iceberg_table", "identifier": "lake.sales.events",
                      "write_mode": "append", "rerun_safe": "no"}]}])["opened"] == 1
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    submitted, refused = db["play"]("appender", "r1", {1: "network_connection_refused", 2: None})
    assert (refused.action, len(submitted)) == ("escalate", 1)
    assert refused.reason.startswith("re-run refused: an output of this job is declared rerun_safe=no")
    _, adjust = db["play"]("appender", "r2", {1: "partitions_8"})
    assert adjust.action == "escalate"
    _, allowed = db["play"]("appender", "r3", {1: "quota_exceeded"})   # never submitted
    assert allowed.action == "retry_after" and "nothing was written" in allowed.reason
    _, undeclared = db["play"]("other", "r1", {1: "network_connection_refused"})
    assert undeclared.action == "retry"
    assert db["q"]("""SELECT f.action, d.action, d.rerun_safe, d.rerun_refused, o.status,
                             f.decision, f.decision_reason = d.reason, d.candidate_id IS NULL
                      FROM decision d JOIN failures f USING (failure_id)
                      JOIN outcome o USING (decision_id) ORDER BY d.decision_id""") == [
        ("retry", "escalate", "no", "declared_unsafe", "not_run", "escalate", True, True),
        ("adjust", "escalate", "no", "declared_unsafe", "not_run", "escalate", True, True),
        ("retry_after", "retry_after", "no", None, "pending", "retry_after", True, False),
        ("retry", "retry", "unknown", None, "pending", "retry", True, False)]
    assert db["q"]("SELECT count(*) FROM job_overrides") == [(0,)]
    assert db["q"]("""SELECT kind, eligible, ineligible_reason LIKE 're-run refused%%'
                      FROM candidate WHERE failure_id = 1""") == [("retry", False, True)]



def test_what_the_attempt_showed_about_its_write_decides_and_is_stored(db, monkeypatch):
    """The outputs and their commit_check through the real tables, the evidence in
    decision.rerun_evidence."""
    from remediator import commit_check, config
    assert ledger.sync_outputs(db["conn"], [
        {"scheduler": "test", "workflow_id": "", "task_id": "appender", "job": "appender",
         "outputs": [{"kind": "iceberg_table", "identifier": "lake.sales.events",
                      "write_mode": "append", "rerun_safe": "no", "commit_check": "snapshot"},
                     {"kind": "path", "identifier": "s3a://lake/audit/", "rerun_safe": "yes",
                      "commit_check": "snapshot"}]},
        {"scheduler": "test", "workflow_id": "", "task_id": "loader", "job": "loader",
         "outputs": [{"kind": "jdbc_table", "identifier": "crm.contacts", "rerun_safe": "no",
                      "write_evidence": "off"}]}])["opened"] == 3
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    job_id = db["q"]("SELECT job_id FROM job WHERE task_id = 'appender'")[0][0]
    assert ledger.job_outputs(db["conn"], job_id, ledger.now(db["conn"])) == [
        {"kind": "iceberg_table", "identifier": "lake.sales.events", "rerun_safe": "no",
         "commit_check": "snapshot", "write_evidence": "on"},
        {"kind": "path", "identifier": "s3a://lake/audit/", "rerun_safe": "yes",
         "commit_check": "snapshot", "write_evidence": "on"}]

    def wrote(state, code):
        return lambda ev: ev.update(writes={"state": state, "code": code})
    asked, answer = [], ["committed"]
    monkeypatch.setattr(config, "commit_check_command", lambda name: "check {identifier}")
    monkeypatch.setattr(commit_check.subprocess, "run", lambda argv, **kw: asked.append(argv[1])
                        or commit_check.subprocess.CompletedProcess(argv, 0, answer[0], ""))
    _, before = db["play"]("appender", "r1", {1: "udf_oom_killed"},
                           mutate=wrote("none", "write_stage_not_started"))
    _, after = db["play"]("appender", "r2", {1: "udf_oom_killed"},
                          mutate=wrote("finished", "write_completed"))
    assert (before.action, after.action, asked) == ("adjust", "escalate", [])
    _, committed = db["play"]("appender", "r3", {1: "udf_oom_killed"},
                              mutate=wrote("started", "write_stage_started"))
    answer[0] = "not_committed"
    _, clean = db["play"]("appender", "r4", {1: "udf_oom_killed"},
                          mutate=wrote("started", "write_stage_started"))
    assert (committed.action, clean.action) == ("escalate", "adjust")
    assert asked == ["lake.sales.events", "lake.sales.events", "s3a://lake/audit/"]
    # A job that writes outside Spark: what Spark ran does not clear it.
    _, outside = db["play"]("loader", "r1", {1: "udf_oom_killed"},
                            mutate=wrote("none", "no_write_query"))
    assert outside.action == "escalate"
    assert db["q"]("""SELECT action, rerun_safe, rerun_refused, rerun_evidence
                      FROM decision ORDER BY decision_id""") == [
        ("adjust", "no", None, "write_stage_not_started"),
        ("escalate", "no", "declared_unsafe", "write_completed"),
        ("escalate", "no", "declared_unsafe", "committed"),
        ("adjust", "no", None, "not_committed"),
        ("escalate", "no", "declared_unsafe", "evidence_off")]
    assert db["q"]("SELECT count(*) FROM job_overrides") == [(2,)]
    # Turning it back on closes the declaration and opens a new one.
    assert ledger.sync_outputs(db["conn"], [
        {"scheduler": "test", "workflow_id": "", "task_id": "loader", "job": "loader",
         "outputs": [{"kind": "jdbc_table", "identifier": "crm.contacts",
                      "rerun_safe": "no"}]}]) == {"opened": 1, "closed": 3, "kept": 0}


def test_jev_failing_is_recorded_and_the_rule_stands(db):
    _, d = db["play"]("orders", "r1", {1: "commit_conflict"}, jev=FakeJev(RuntimeError("down")))
    assert d.action == "retry_after"
    assert db["q"]("SELECT status, score, context IS NOT NULL FROM judgment") == [("error", None, True)]
    assert db["q"]("SELECT position, eligible FROM candidate ORDER BY 1") == [(1, True), (2, False)]


def test_jev_is_called_with_no_transaction_open(db):
    """A slow model must not hold locks: when Jev is asked, the judging connection is idle
    and the failure and its candidates are already committed, the decision not yet made."""
    from psycopg2.extensions import TRANSACTION_STATUS_IDLE
    seen = []

    def answer(state):
        live = [c for c in db["opened"] if not c.closed]
        seen.append(([c.info.transaction_status for c in live],
                     db["q"]("SELECT (SELECT count(*) FROM failures), (SELECT count(*) FROM candidate), "
                             "(SELECT count(*) FROM decision)")))
        return 0.5
    db["play"]("orders", "r1", {1: "commit_conflict"}, jev=FakeJev(answer))
    assert seen == [([TRANSACTION_STATUS_IDLE], [(1, 2, 0)])]
    assert db["q"]("SELECT count(*) FROM decision") == [(1,)]


def test_the_shipped_declaration_groups_the_commit_conflict_writers(db):
    """config/job_outputs.yaml through the real sync and the real grouping query, with
    the fixture built from the job's real log and the identity the adapter reports."""
    from remediator import cli
    root = pathlib.Path(__file__).resolve().parent.parent
    stats = ledger.sync_outputs(db["conn"], cli.load_outputs(root / "config" / "job_outputs.yaml"))
    assert stats == {"opened": 3, "closed": 0, "kept": 0}
    db["q"]("UPDATE job_output SET valid_from = '2026-01-01' RETURNING 1")
    out = []
    for job, at in (("commit_conflict_b", "2026-12-09T05:34:04Z"),
                    ("commit_conflict_c", "2026-12-09T05:34:05Z")):
        out.append(db["play"](job, "r1", {1: "iceberg_commit_conflict"}, failed_at=at,
                              scheduler="airflow:local", workflow_id=f"spark_{job}",
                              task_id="run")[1])
    assert [(d.error_code, d.action, d.incident_id, d.alert) for d in out] == [
        ("commit_conflict", "retry_after", None, True),
        ("commit_conflict", "retry_after", 1, True)]
    assert db["q"]("""SELECT i.status, d.identifier, count(*)
                      FROM incident i JOIN dataset d USING (dataset_id)
                      JOIN incident_member m USING (incident_id) GROUP BY 1, 2""") == [
        ("suspected", "lake.repro.orders", 2)]
    assert db["q"]("SELECT DISTINCT eligible FROM candidate") == [(True,)]   # declared safe


def test_a_hang_is_stored_like_any_failure_and_found_again_once_its_job_is_stopped(
        db, monkeypatch, evidence):
    """A timed-out attempt: the failure, its signals and the decision are rows like any
    other, and after the job is stopped the decision is still found by the attempt."""
    jt = FixtureJobType(evidence, {1: "hang_no_executors"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("orders_daily", "nightly", 1, scheduler="test")
    core.overrides_for(run, log=db["log"].append)
    jt.submit(run, {})
    d = core.judge(run, log=db["log"].append, jev_client=None, signal="timeout")
    assert (d.action, d.delay_s, d.error_code) == ("retry_after", 300, "hang_no_executors")
    assert core.stop_unit(run, log=db["log"].append) is True and jt.find(run) is None

    assert db["q"]("""SELECT f.state, f.error_code, f.failure_mode, f.error_class, f.action,
                             f.raw->>'signal', f.raw->'live'->>'state', a.state, o.status
                      FROM failures f JOIN attempt a ON a.attempt_id = f.attempt_id
                      JOIN decision d ON d.failure_id = f.failure_id
                      JOIN outcome o ON o.decision_id = d.decision_id""") == [
        ("FAILED", "hang_no_executors", "unschedulable", "timeout", "retry_after",
         "timeout", "RUNNING", "FAILED", "pending")]
    assert {"task.timeout", "live.executors=none"} <= {
        r[0] for r in db["q"]("SELECT key FROM signals")}

    again = core.judge(run, log=db["log"].append, jev_client=None, signal="timeout")
    assert (again.decision_id, again.action, again.delay_s) == (d.decision_id, "retry_after", 300)
    assert db["q"]("SELECT count(*) FROM decision") == [(1,)]


# ---------------------------------------------------------------- kept settings

def _kept(db):
    return db["q"]("""SELECT target_path, value, original_value, successes, held,
                             expires_at > now() + interval '29 days'
                      FROM job_overrides WHERE succeeded_at IS NOT NULL ORDER BY target_path""")


def _stepdowns(db):
    return db["q"]("""SELECT from_value, to_value, original_value, cause, outcome,
                             failure_id IS NOT NULL
                      FROM override_stepdown ORDER BY stepdown_id""")


def test_a_kept_override_is_stepped_back_after_enough_runs_and_removed_at_the_original(db):
    # This is about stepping a kept value back, so the partition rule is the plain one that
    # keeps doubling (the shipped rule moves to the executor heap after one try).
    db["q"]("UPDATE remediation_rules SET condition = NULL "
            "WHERE error_code = 'skew_partition' AND priority = 2 RETURNING 1")
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: "partitions_8", 3: None})
    assert _kept(db) == [(PARTITIONS, "400", "8", 0, False, True)]
    assert db["q"]("SELECT original_value FROM decision ORDER BY decision_id") == [("8",), ("8",)]
    for n in range(5):
        assert db["play"]("partitions_8", f"ok{n}", {1: None})[0] == [{PARTITIONS: "400"}]
    assert _kept(db) == [(PARTITIONS, "400", "8", 5, False, True)]
    # The sixth run tries 200 and completes: 200 is the kept value now.
    assert db["play"]("partitions_8", "probe1", {1: None})[0] == [{PARTITIONS: "200"}]
    assert _kept(db) == [(PARTITIONS, "200", "8", 0, False, True)]
    assert db["q"]("SELECT settings FROM attempt ORDER BY attempt_id DESC LIMIT 1") == [
        ({PARTITIONS: "200"},)]
    for n in range(5):
        db["play"]("partitions_8", f"ok2{n}", {1: None})
    # Then the job's own 8: no setting is submitted, and the override goes.
    assert db["play"]("partitions_8", "probe2", {1: None})[0] == [{}]
    assert _kept(db) == []
    assert _stepdowns(db) == [("400", "200", "8", "successes", "succeeded", False),
                              ("200", "8", "8", "successes", "succeeded", False)]
    assert db["play"]("partitions_8", "after", {1: None})[0] == [{}]


def test_a_step_back_that_fails_goes_back_up_is_held_and_tried_again_when_expired(db):
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    for n in range(5):
        db["play"]("partitions_8", f"ok{n}", {1: None})
    submitted, d = db["play"]("partitions_8", "probe", {1: "partitions_8", 2: None})
    assert submitted == [{}, {PARTITIONS: "200"}] and d is None
    assert _stepdowns(db) == [("200", "8", "8", "successes", "failed_same", True)]
    assert _kept(db) == [(PARTITIONS, "200", "8", 1, True, True)]
    assert db["q"]("""SELECT d.action, d.reason, d.original_value, o.status, c.from_value,
                             c.to_value
                      FROM decision d JOIN outcome o USING (decision_id)
                      JOIN candidate c USING (candidate_id)
                      ORDER BY d.decision_id DESC LIMIT 1""") == [
        ("adjust", f"step-down of {PARTITIONS} to 8 failed (skew_partition): retrying with "
                   f"the kept 200", "8", "succeeded", "8", "200")]
    assert db["q"]("SELECT count(*) FROM job_overrides") == [(1,)]
    # Judging the failed step-down again returns the same decision and changes nothing.
    again = core.judge(RunIdentity("partitions_8", "probe", 1, scheduler="test"),
                       log=db["log"].append, jev_client=None)
    assert again.applied == {PARTITIONS: "200"} and len(_stepdowns(db)) == 1
    for n in range(6):                                           # held: not tried again
        assert db["play"]("partitions_8", f"held{n}", {1: None})[0] == [{PARTITIONS: "200"}]
    db["q"]("UPDATE job_overrides SET expires_at = now() - interval '1 second' RETURNING 1")
    assert db["play"]("partitions_8", "expired", {1: None})[0] == [{}]
    assert _stepdowns(db)[-1] == ("200", "8", "8", "expired", "succeeded", False)
    assert _kept(db) == []


def test_a_job_declared_unsafe_keeps_its_override_past_the_expiry(db):
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    run = RunIdentity("partitions_8", "monday", 1, scheduler="test")
    ledger.sync_outputs(db["conn"], [{
        "scheduler": run.scheduler, "workflow_id": run.workflow_id, "task_id": run.job,
        "outputs": [{"kind": "iceberg_table", "identifier": "lake.t", "rerun_safe": "no"}]}])
    db["q"]("UPDATE job_overrides SET expires_at = now() - interval '1 second', successes = 9 "
            "RETURNING 1")
    assert db["play"]("partitions_8", "later", {1: None})[0] == [{PARTITIONS: "200"}]
    assert _stepdowns(db) == []


def test_an_attempt_that_was_never_judged_closes_its_step_down_as_unobserved(db, monkeypatch,
                                                                              evidence):
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    db["q"]("UPDATE job_overrides SET successes = 5 RETURNING 1")
    run = RunIdentity("partitions_8", "probe", 1, scheduler="test")
    assert core.overrides_for(run, log=db["log"].append) == {}
    assert core.overrides_for(run, log=db["log"].append) == {}
    assert core.overrides_for(dataclasses.replace(run, attempt=2), log=db["log"].append) == {
        PARTITIONS: "200"}
    assert _stepdowns(db) == [("200", "8", "8", "successes", "unobserved", False)]
    assert _kept(db) == [(PARTITIONS, "200", "8", 0, True, True)]


def test_the_overrides_command_lists_and_clears(db, capsys):
    from remediator import cli
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None}, workflow_id="dag_a")
    db["play"]("partitions_8", "monday", {1: "driver_broadcast", 2: None}, workflow_id="dag_b")
    db["play"]("partitions_8", "tuesday", {1: None}, workflow_id="dag_a")
    capsys.readouterr()
    assert cli.main(["overrides", "list"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].split() == ["job", "setting", "original", "current", "since", "successes",
                              "expires", "note"]
    today = db["q"]("SELECT to_char(now(), 'YYYY-MM-DD'), "
                    "to_char(now() + interval '30 days', 'YYYY-MM-DD')")[0]
    assert out[1].split() == ["test/dag_a/partitions_8", PARTITIONS, "8", "200", today[0], "1",
                              today[1]]
    assert out[2].split() == ["test/dag_b/partitions_8", "driver.memory", "1g", "2g", today[0],
                              "0", today[1]]
    assert out[3] == "2 kept override(s)"
    assert cli.main(["overrides", "list", "--job", "partitions_8", "--workflow", "dag_b",
                     "--json"]) == 0
    [row] = json.loads(capsys.readouterr().out)
    assert (row["workflow_id"], row["target_path"], row["original_value"], row["value"],
            row["held"], row["expired"]) == ("dag_b", "driver.memory", "1g", "2g", False, False)
    # The name alone means two jobs: clear refuses to guess.
    with pytest.raises(SystemExit) as exc:
        cli.main(["overrides", "clear", "partitions_8"])
    assert "names 2 jobs (test/dag_a/partitions_8, test/dag_b/partitions_8)" in str(exc.value)
    with pytest.raises(SystemExit):
        cli.main(["overrides", "clear", "no_such_job"])
    assert cli.main(["overrides", "clear", "partitions_8", "--workflow", "dag_a",
                     "--setting", "executor.memory"]) == 0           # not a kept setting
    assert cli.main(["overrides", "clear", "partitions_8", "--workflow", "dag_a"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == ["0 kept override(s) deleted for partitions_8 (executor.memory)",
                   "1 kept override(s) deleted for partitions_8 (every setting)"]
    assert db["play"]("partitions_8", "wednesday", {1: None}, workflow_id="dag_a")[0] == [{}]
    assert db["play"]("partitions_8", "wednesday", {1: None}, workflow_id="dag_b")[0] == [
        {"driver.memory": "2g"}]


def test_cleanup_reads_from_the_ledger_which_units_are_done_with(db, monkeypatch, evidence):
    """One run: attempt 1 failed and was judged, attempt 2 completed. Their units may go;
    a unit whose failure is only stored (the CLI, no decision), one the ledger has never
    seen and one in another cluster may not."""
    db["play"]("partitions_8", "monday", {1: "partitions_8", 2: None})
    rows = db["q"]("SELECT unit_cluster, unit_namespace, unit_uid, unit_name, state FROM attempt "
                   "ORDER BY try_number")
    cluster, namespace = rows[0][0], rows[0][1]
    ev = evidence("ansi_error")
    ev.update(app_name="by-hand",
              unit={"cluster": cluster, "namespace": namespace, "uid": "uid-by-hand"})
    from remediator.jobtypes.spark import JOB_TYPE as SPARK
    ledger.store_failure(ledger.connect(), ev, SPARK.classify(ev),
                         {"action": "escalate", "no_suggest_reason": "x"})
    got = ledger.unit_records(db["conn"], cluster, [r[2] for r in rows] + ["uid-by-hand", "nobody"])
    failed, completed, by_hand = (got[(namespace, uid)] for uid in
                                  (rows[0][2], rows[1][2], "uid-by-hand"))
    assert failed["failure_id"] and failed["decision_id"] and failed["attempt_state"] == "FAILED"
    assert completed == {"failure_id": None, "decision_id": None, "attempt_state": "COMPLETED"}
    assert by_hand["failure_id"] and by_hand["decision_id"] is None
    assert (namespace, "nobody") not in got and len(got) == 3
    assert ledger.unit_records(db["conn"], "another-cluster", [r[2] for r in rows]) == {}

    old = "2026-01-01T00:00:00Z"
    units = [{"name": name, "cluster": cluster, "namespace": namespace, "uid": uid,
              "state": state, "ended": True, "ended_at": old}
             for name, uid, state in ((rows[0][3], rows[0][2], "FAILED"),
                                      (rows[1][3], rows[1][2], "COMPLETED"),
                                      ("by-hand", "uid-by-hand", "FAILED"),
                                      ("nobody", "nobody", "FAILED"))]
    deleted = []
    jt = jobtypes.get("spark")
    jt.units = lambda: units
    jt.delete_unit = lambda unit, dry_run=False: deleted.append((unit["name"], dry_run)) or {
        "deleted": True, "pods": [], "why": None}
    done = core.cleanup(retention_s=86400, dry_run=True, log=db["log"].append)
    assert deleted == [(rows[0][3], True), (rows[1][3], True)]
    assert {k["name"]: k["why"] for k in done["kept"]} == {
        "by-hand": "its failure is stored but no decision was made on it",
        "nobody": "its failure is not in the ledger: not judged yet"}
    del deleted[:]
    core.cleanup(retention_s=86400, classified=True, log=db["log"].append)
    assert sorted(d[0] for d in deleted) == sorted([rows[0][3], rows[1][3], "by-hand"])


def test_the_model_in_shadow_stores_its_features_through_the_real_ledger(db, monkeypatch, tmp_path):
    """REMEDIATOR_MODEL=shadow: a judgment row with the features, status no_model without a
    model file; the decision is the rule's, as without it."""
    from remediator import config
    monkeypatch.setattr(config, "MODEL", "shadow")
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    _, d = db["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == "retry_after"
    assert db["q"]("""SELECT judge, status, score, features->>'version',
                            features->'cat'->>'error_code', features->'cat'->>'kind'
                     FROM judgment""") == [
        ("model", "no_model", None, "1", "commit_conflict", "retry_after")]
    assert db["q"]("SELECT count(*) FROM judgment WHERE features::text ~ 'orders'") == [(0,)]


def test_reclassify_replays_a_decision_with_the_settings_its_run_had_already_changed(db, capsys):
    """The second failure of a run was judged knowing the first one moved the partition
    count (so the executor heap came next). `make reclassify` has to give the rules the same
    overrides, or it reports a difference that is not one."""
    from remediator import cli
    submitted, decision = db["play"]("partitions_8", "monday",
                                     {1: "partitions_8", 2: "partitions_8", 3: None})
    assert [list(s) for s in submitted] == [[], [PARTITIONS], [PARTITIONS, "executor.memory"]]
    rows = db["q"]("SELECT suggest_path FROM failures ORDER BY failure_id")
    assert [r[0] for r in rows] == [PARTITIONS, "executor.memory"]
    capsys.readouterr()
    assert cli.main(["reclassify"]) == 0
    assert "0 of 2 changed" in capsys.readouterr().out
