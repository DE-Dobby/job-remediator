"""ledger.py against a real Postgres: the schema, the migrations and every statement.

Skipped unless REMEDIATOR_TEST_DSN points at a database you can create schemas in, e.g.

    docker run -d --rm --name ledger-test -e POSTGRES_PASSWORD=t -p 127.0.0.1:55439:5432 postgres:17
    REMEDIATOR_TEST_DSN="host=127.0.0.1 port=55439 user=postgres password=t dbname=postgres" make test

Each test runs in its own throwaway schema, dropped afterwards.
"""
import datetime
import os
import pathlib
import uuid

import pytest

from remediator import ledger, rules
from remediator.core import RunIdentity
from remediator.jobtypes.spark import JOB_TYPE as SPARK

DSN = os.environ.get("REMEDIATOR_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
PARTITIONS = "conf.spark.sql.shuffle.partitions"
SQL = pathlib.Path(__file__).resolve().parent.parent / "infra" / "sql"
MIGRATIONS = ("03-ops-migrate-seams.sql", "04-ops-migrate-actions.sql",
              "05-ops-migrate-ontology.sql", "06-ops-migrate-resource-incidents.sql",
              "07-ops-migrate-recurrence.sql", "08-ops-migrate-rerun-safety.sql",
              "09-ops-migrate-rerun-evidence.sql", "10-ops-migrate-relative-steps.sql",
              "11-ops-migrate-judge-queue.sql", "12-ops-migrate-advice.sql", "13-ops-migrate-model.sql", "14-ops-migrate-graph.sql", "15-ops-migrate-llm-judge.sql", "16-ops-migrate-conservative-rules.sql", "17-ops-migrate-exception-fixes.sql", "18-ops-migrate-learning.sql", "19-ops-migrate-fall-through.sql")
T0 = datetime.datetime(2026, 11, 20, 3, 0, tzinfo=datetime.timezone.utc)


def _run(conn, *files):
    with conn.cursor() as cur:
        for f in files:
            cur.execute((SQL / f).read_text())
    conn.commit()


@pytest.fixture
def base():
    """A connection to an empty schema holding only 01-ops-schema.sql."""
    import psycopg2
    conn = psycopg2.connect(DSN)
    schema = f"t_{uuid.uuid4().hex[:12]}"
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema}")
    conn.commit()
    _run(conn, "01-ops-schema.sql")
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA {schema} CASCADE")
    conn.commit()
    conn.close()


@pytest.fixture
def conn(base):
    _run(base, *MIGRATIONS, "02-ops-seed.sql")
    return base


def q(conn, sql, *params):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    conn.commit()
    return rows


def db_now(conn):
    """The clock rows are stamped by; this machine's can be behind or ahead of it."""
    return q(conn, "SELECT clock_timestamp()")[0][0]


def run_of(job="partitions_8", key="r1", attempt=1, dag=None, **kw):
    return RunIdentity(job, key, attempt, scheduler="airflow:test",
                       workflow_id=dag or f"dag_{job}", task_id="run", **kw)


def fail(conn, evidence, run, fixture="partitions_8", minutes=0.0, uid=None):
    """Store one failed attempt of `run` as the collector would have seen it.

    Returns:
        (failure_id, ids, cls, sug)
    """
    ids = ledger.ensure_run(conn, run)
    ev = evidence(fixture)
    name = f"{run.job}-{run.run_key}-t{run.attempt}"
    ev.update(app_name=name, run_id=name,
              failed_at=(T0 + datetime.timedelta(minutes=minutes)).isoformat(),
              unit={"cluster": "c1", "namespace": "spark", "uid": uid or f"uid-{name}"})
    cls = SPARK.classify(ev)
    sug = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                        SPARK.current_value)
    fid = ledger.store_failure(conn, ev, cls, sug, run, ids, SPARK.store_details,
                               signals=SPARK.signals(ev, cls), classifier_ver="1")
    return fid, ids, cls, sug


def decide(conn, fid, cls, sug, action=None, **kw):
    action = action or sug["action"]
    d = {"action": action, "reason": f"test {action}", "error_code": cls["error_code"],
         "failure_mode": cls["failure_mode"], "classifier_ver": "1", "observe_window_s": 3600,
         "env": "reproduction", "delay_s": sug.get("delay_s"), **kw}
    if action == "adjust" and "override" not in kw:
        d["override"] = (sug["suggest_path"], sug["suggest_to"])
    return ledger.decide(conn, fid, d)


def settings(conn, ids):
    return {o["target_path"]: o["value"] for o in ledger.read_overrides(conn, ids)}


def outcome(conn, decision_id):
    return q(conn, "SELECT status FROM outcome WHERE decision_id = %s", decision_id)[0][0]


# ---------------------------------------------------------------- schema and seed

def test_migrations_keep_old_rows_and_can_run_twice(base):
    _run(base, "03-ops-migrate-seams.sql", "04-ops-migrate-actions.sql")
    with base.cursor() as cur:
        cur.execute("""INSERT INTO job_overrides (job_name, target_path, value, succeeded_at)
                       VALUES ('worked', 'executor.memory', '1g', now())""")
        cur.execute("""INSERT INTO error_types VALUES ('old', 'old', 'old', true);
                       INSERT INTO remediation_rules
                         (error_code, target_path, direction, steps)
                       VALUES ('old', 'executor.memory', 'up', '["1g"]');
                       INSERT INTO failures (app_name, job_name, error_code, decision)
                       VALUES ('old-app', 'worked', 'old', 'adjust');
                       INSERT INTO runs (run_id, job_name) VALUES ('old-app', 'worked')""")
    _run(base, *MIGRATIONS, *MIGRATIONS, "02-ops-seed.sql", "02-ops-seed.sql")
    assert q(base, "SELECT count(*), count(*) FILTER (WHERE job_type = 'spark') "
                   "FROM error_types") == [(48 + 1, 40 + 1)]
    assert q(base, "SELECT count(*) FROM remediation_rules") == [(59 + 1,)]
    assert q(base, "SELECT action FROM remediation_rules WHERE error_code = 'old'") == [("adjust",)]
    # Old rows are still there. The failure's name stands in for the uid it never had.
    assert q(base, "SELECT unit_uid, attempt_id, decision FROM failures") == [
        ("name:old-app", None, "adjust")]
    assert q(base, "SELECT count(*) FROM runs") == [(1,)]
    assert q(base, "SELECT job_name, value, job_id FROM job_overrides") == [("worked", "1g", None)]
    assert q(base, "SELECT scope, mode, active, t_accept FROM cascade_policy") == [
        ("all", "shadow", True, None)]
    # A name can be reused after deletion; only the unit identity is unique.
    with base.cursor() as cur:
        cur.execute("INSERT INTO failures (app_name, unit_uid) VALUES ('old-app', 'uid-2')")
    base.commit()


def test_seed_matches_the_rules_fixture(conn, ruleset):
    """tests/fixtures/rules.json is what the other tests judge with; keep it the seed."""
    with conn.cursor() as cur:
        cur.execute("SELECT error_code FROM error_types")
        codes = [r[0] for r in cur.fetchall()]
    for code in codes + ["brand_new"]:
        retryable, rows = rules.load(conn, code)
        want_retryable, want = ruleset(code)
        strip = lambda rs: [{k: v for k, v in r.items() if k not in ("rule_id", "error_code")}
                            for r in rs]
        assert (code, retryable, strip(rows)) == (code, want_retryable, strip(want))
    assert ledger.error_provenance(conn, "heap") == "reproduced"
    assert ledger.error_provenance(conn, "commit_conflict") == "by_name"
    assert ledger.error_provenance(conn, "brand_new") is None


def test_rule_shape_is_checked(conn):
    import psycopg2
    bad = ["('heap', 9, 'retry_after', NULL, NULL)",          # retry_after needs a delay
           "('heap', 9, 'retry', 60, NULL)",                  # only retry_after has one
           "('heap', 9, 'retry', NULL, 'executor.memory')",   # only adjust has a lever
           "('heap', 9, 'adjust', NULL, NULL)",               # adjust needs one
           "('heap', 9, 'page_someone', NULL, NULL)"]
    for row in bad:
        with conn.cursor() as cur, pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute("INSERT INTO remediation_rules "
                        f"(error_code, priority, action, delay_s, target_path) VALUES {row}")
        conn.rollback()


def test_an_adjust_rule_has_fixed_steps_or_a_relative_step_not_both(conn):
    import psycopg2
    insert = ("INSERT INTO remediation_rules (error_code, priority, target_path, direction, "
              "steps, step_by) VALUES ('heap', 9, 'executor.cores', %s, %s, %s)")
    for direction, steps, step_by in (("up", None, None),                 # no way to move
                                      ("up", '["1"]', '{"add": 1}'),       # two ways
                                      ("down", None, '{"factor": 2}')):   # relative is up only
        with conn.cursor() as cur, pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(insert, (direction, steps, step_by))
        conn.rollback()
    with conn.cursor() as cur:
        cur.execute(insert, ("up", None, '{"add": 1, "ceiling": 8}'))
    conn.commit()
    [rule] = [r for r in rules.load(conn, "heap")[1] if r["target_path"] == "executor.cores"]
    assert rule["step_by"] == {"add": 1, "ceiling": 8} and rule["steps"] is None


OLD_SEED = {   # (error_code, priority) -> the fixed steps the seed had before migration 10
    ("heap", 1): '["512m","640m","1g","1280m","1536m"]',
    ("driver", 0): '["512m","768m","1g","1536m"]',
    ("python_mem", 1): '["256m","512m","1g"]',
    ("jvm_overhead", 1): '["384m","1g","2g"]',
    # skew_partition's partition rule was priority 1; it is 2 since migration 20 (the fresh
    # seed this test starts from has it there), so it is not reverted here
    ("disk_space", 1): '["200","400","800"]',
}


def test_migration_10_converts_the_seeded_steps_and_leaves_changed_rules(conn):
    """A ledger made before migration 10 holds the old fixed steps; it must end up with
    the rules a new ledger is seeded with, except where somebody changed them."""
    fresh = {(r[0], r[1]): r[2:] for r in q(conn, """
        SELECT error_code, priority, steps, step_by, step_default FROM remediation_rules""")}
    with conn.cursor() as cur:
        for (code, priority), steps in OLD_SEED.items():
            cur.execute("""UPDATE remediation_rules SET steps = %s, step_by = NULL
                           WHERE error_code = %s AND priority = %s""", (steps, code, priority))
        cur.execute("""UPDATE remediation_rules SET step_default = NULL
                       WHERE error_code = 'jvm_overhead'""")
        cur.execute("""UPDATE remediation_rules SET steps = '["1g","2g","4g"]'
                       WHERE error_code = 'heap'""")              # changed by hand
    conn.commit()
    _run(conn, "10-ops-migrate-relative-steps.sql", "02-ops-seed.sql")
    now = {(r[0], r[1]): r[2:] for r in q(conn, """
        SELECT error_code, priority, steps, step_by, step_default FROM remediation_rules""")}
    assert now.pop(("heap", 1)) == (["1g", "2g", "4g"], None, None)
    fresh.pop(("heap", 1))
    assert now == fresh
    assert (sum(1 for steps, step_by, _ in now.values() if step_by)
            == sum(1 for steps, step_by, _ in fresh.values() if step_by))


def test_the_original_value_is_kept_with_the_decision_and_the_override(conn, evidence):
    """partitions_8 runs with 8 partitions: 200, then 400 in the same run, are both steps from
    an original of 8, and the run after next still knows it."""
    fid, ids, cls, sug = fail(conn, evidence, run_of())
    assert (sug["suggest_from"], sug["suggest_to"], sug["original"]) == ("8", "200", "8")
    decide(conn, fid, cls, sug, original=sug["original"])
    [o] = ledger.read_overrides(conn, ids)
    assert (o["value"], o["original_value"]) == ("200", "8")
    # The next attempt failed with 200: its step is taken with the original in hand.
    ev = evidence("partitions_8")
    ev["config"]["conf"]["spark.sql.shuffle.partitions"] = "200"
    again = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                          SPARK.current_value, None, {PARTITIONS: o["original_value"]})
    assert (again["suggest_from"], again["suggest_to"], again["original"]) == ("200", "400", "8")
    fid2, _, cls2, _ = fail(conn, evidence, run_of(attempt=2))
    decide(conn, fid2, cls2, again, original=None)       # not given again: the row keeps it
    [o] = ledger.read_overrides(conn, ids)
    assert (o["value"], o["original_value"]) == ("400", "8")
    assert q(conn, "SELECT original_value FROM decision ORDER BY decision_id") == [("8",), (None,)]
    ledger.mark_overrides_succeeded(conn, ids)
    [kept] = ledger.read_overrides(conn, ledger.ensure_run(conn, run_of(key="r2")))
    assert (kept["value"], kept["original_value"], kept["own"]) == ("400", "8", False)
    [row] = [r for r in ledger.stored_failures(conn) if r["failure_id"] == fid]
    assert (row["suggest_path"], row["original_value"]) == (PARTITIONS, "8")


# ---------------------------------------------------------------- identity

def test_a_job_is_its_scheduler_workflow_and_task_not_its_name(conn):
    a = ledger.ensure_run(conn, run_of("load", "r1", dag="dag_a"))
    assert ledger.ensure_run(conn, run_of("load", "r1", 2, dag="dag_a")) == a
    b = ledger.ensure_run(conn, run_of("load", "r1", dag="dag_b"))       # same name, other DAG
    other = RunIdentity("load", "r1", 1, scheduler="airflow:other", workflow_id="dag_a",
                        task_id="run")
    c = ledger.ensure_run(conn, other)                                   # other deployment
    assert len({a.job_id, b.job_id, c.job_id}) == 3
    mapped = ledger.ensure_run(conn, run_of("load", "r1", dag="dag_a", map_index=3))
    assert mapped.job_id == a.job_id and mapped.job_run_id != a.job_run_id
    by_hand = ledger.ensure_run(conn, RunIdentity("load", "r1", 1))
    assert q(conn, "SELECT scheduler, workflow_id, task_id FROM job WHERE job_id = %s",
             by_hand.job_id) == [("manual", "", "load")]


def test_a_run_without_an_id_gets_no_row(conn):
    for key in (None, "", "unknown"):
        with pytest.raises(ValueError):
            ledger.ensure_run(conn, run_of("load", key))
    assert q(conn, "SELECT count(*) FROM job_run") == [(0,)]


def test_the_data_interval_is_kept_on_the_run(conn):
    run = run_of(interval_start="2026-11-19T00:00:00+00:00", interval_end="2026-11-20T00:00:00+00:00")
    ids = ledger.ensure_run(conn, run)
    ledger.ensure_run(conn, run_of())                # a later call without it keeps it
    [(start, end)] = q(conn, "SELECT interval_start, interval_end FROM job_run "
                             "WHERE job_run_id = %s", ids.job_run_id)
    assert (start.day, end.day) == (19, 20)


def test_overrides_are_not_shared_between_jobs_of_the_same_name(conn, evidence):
    fid, a, cls, sug = fail(conn, evidence, run_of("load", "r1", dag="dag_a"))
    decide(conn, fid, cls, sug)
    ledger.mark_overrides_succeeded(conn, a)
    assert settings(conn, ledger.ensure_run(conn, run_of("load", "r2", dag="dag_a"))) == {
        PARTITIONS: "200"}
    assert settings(conn, ledger.ensure_run(conn, run_of("load", "r1", dag="dag_b"))) == {}


# ---------------------------------------------------------------- failures

def test_storing_a_failure_twice_returns_the_same_id(conn, evidence):
    run = run_of()
    fid, ids, cls, sug = fail(conn, evidence, run)
    again, *_ = fail(conn, evidence, run)
    assert again == fid
    assert q(conn, "SELECT count(*) FROM failures") == [(1,)]
    assert q(conn, "SELECT count(*) FROM failure_executors WHERE failure_id = %s", fid) == [(2,)]
    assert q(conn, "SELECT run_key, attempt, job_type, job_kind, classifier_ver, job_id, "
                   "attempt_id IS NOT NULL FROM failures") == [
        ("r1", 1, "spark", "batch", "1", ids.job_id, True)]
    assert ledger.attempt_has_failure(conn, ids, run)
    assert not ledger.attempt_has_failure(conn, ids, run_of(attempt=2))
    [row] = ledger.stored_failures(conn)
    assert SPARK.classify(row["raw"])["error_code"] == row["error_code"] == "skew_partition"


def test_the_same_name_with_another_uid_is_another_failure(conn, evidence):
    a, *_ = fail(conn, evidence, run_of(key="r1"), uid="uid-1")
    b, *_ = fail(conn, evidence, run_of(key="r1", attempt=2), uid="uid-2")
    assert a != b


def test_signals_are_stored_under_fixed_keys(conn, evidence):
    fid, *_ = fail(conn, evidence, run_of("orders", "r1"), "commit_conflict")
    keys = [r[0] for r in q(conn, "SELECT key FROM signals WHERE failure_id = %s ORDER BY key", fid)]
    assert "exception=CommitFailedException" in keys and "exit_code=1" in keys


def test_a_failure_stored_from_outside_is_adopted_by_its_attempt(conn, evidence):
    ev = evidence("partitions_8")
    ev.update(app_name="partitions_8-r1-t1", unit={"cluster": "c1", "namespace": "spark",
                                               "uid": "uid-partitions_8-r1-t1"})
    cls = SPARK.classify(ev)
    outside = ledger.store_failure(conn, ev, cls, {"action": "adjust"}, None, None)
    assert q(conn, "SELECT attempt_id, job_id FROM failures") == [(None, None)]
    fid, ids, *_ = fail(conn, evidence, run_of())
    assert fid == outside
    assert q(conn, "SELECT attempt_id IS NOT NULL, job_id FROM failures") == [(True, ids.job_id)]


def test_previous_attempt_and_as_is_count_are_per_run(conn, evidence):
    run, nxt = run_of("orders", "r1"), run_of("orders", "r1", 2)
    fid, ids, cls, sug = fail(conn, evidence, run, "commit_conflict")
    assert ledger.previous_attempt(conn, ids, run) is None
    assert ledger.previous_attempt(conn, ids, nxt) == {
        "error_code": "commit_conflict", "suggest_path": None, "suggest_to": None,
        "failure_id": fid}
    assert ledger.asis_retries(conn, ids, nxt) == 0            # stored, not decided yet
    decide(conn, fid, cls, sug)
    assert ledger.asis_retries(conn, ids, nxt) == 1
    assert ledger.asis_retries(conn, ids, run) == 0            # only earlier attempts
    other = ledger.ensure_run(conn, run_of("orders", "r2", 2))
    assert ledger.previous_attempt(conn, other, run_of("orders", "r2", 2)) is None
    assert ledger.asis_retries(conn, other, run_of("orders", "r2", 2)) == 0


# ---------------------------------------------------------------- decisions

def test_a_decision_is_made_once(conn, evidence):
    fid, ids, cls, sug = fail(conn, evidence, run_of())
    assert ledger.get_decision(conn, fid) is None
    first, made = decide(conn, fid, cls, sug)
    assert made and (first["action"], first["target_path"], first["to_value"]) == (
        "adjust", None, None)                      # no candidate was stored in this test
    again, made_again = decide(conn, fid, cls, sug, action="escalate", reason="changed my mind")
    assert not made_again and again == first == ledger.get_decision(conn, fid)
    assert q(conn, "SELECT count(*) FROM decision") == [(1,)]
    assert q(conn, "SELECT decision, decision_reason FROM failures") == [("adjust", "test adjust")]
    assert q(conn, "SELECT value, decision_id FROM job_overrides") == [("200", first["decision_id"])]
    assert outcome(conn, first["decision_id"]) == "pending"


def test_decision_outcome_and_override_are_one_transaction(conn, evidence):
    import psycopg2
    fid, ids, cls, sug = fail(conn, evidence, run_of())
    with pytest.raises(psycopg2.errors.NotNullViolation):
        decide(conn, fid, cls, sug, override=(None, "200"))     # the override cannot be written
    conn.rollback()
    assert q(conn, "SELECT (SELECT count(*) FROM decision), (SELECT count(*) FROM outcome), "
                   "(SELECT count(*) FROM job_overrides)") == [(0, 0, 0)]
    assert q(conn, "SELECT decision FROM failures") == [(None,)]
    _, made = decide(conn, fid, cls, sug)                       # and it can still be decided
    assert made


def test_escalate_is_not_run_and_never_pending(conn, evidence):
    fid, ids, cls, sug = fail(conn, evidence, run_of())
    row, _ = decide(conn, fid, cls, sug, action="escalate")
    assert outcome(conn, row["decision_id"]) == "not_run"
    assert settings(conn, ids) == {}


def test_a_decision_keeps_the_rerun_safety_it_saw_and_why_it_refused(conn, evidence):
    import psycopg2
    fid, ids, cls, sug = fail(conn, evidence, run_of())
    decide(conn, fid, cls, sug, action="escalate", reason="re-run refused: declared no",
           rerun_safe="no", rerun_refused="declared_unsafe", rerun_evidence="write_completed")
    other, *_ = fail(conn, evidence, run_of(key="r2"))
    decide(conn, other, cls, sug)                               # a caller that says nothing
    assert q(conn, """SELECT d.action, d.rerun_safe, d.rerun_refused, d.rerun_evidence,
                             f.decision_reason
                      FROM decision d JOIN failures f USING (failure_id)
                      ORDER BY d.decision_id""") == [
        ("escalate", "no", "declared_unsafe", "write_completed", "re-run refused: declared no"),
        ("adjust", None, None, None, "test adjust")]
    assert settings(conn, ids) == {}
    third, *_ = fail(conn, evidence, run_of(key="r3"))
    with pytest.raises(psycopg2.errors.CheckViolation):
        decide(conn, third, cls, sug, action="escalate", rerun_refused="because")
    conn.rollback()


def test_the_next_attempt_carries_the_decision_and_its_real_settings(conn, evidence):
    run, nxt = run_of(), run_of(attempt=2)
    ids = ledger.ensure_run(conn, run)
    assert ledger.begin_attempt(conn, ids, run, {}) is None
    fid, _, cls, sug = fail(conn, evidence, run)
    d, _ = decide(conn, fid, cls, sug, usage=("FAILED", 147.0, 0.08))
    applied = settings(conn, ids)
    assert ledger.begin_attempt(conn, ids, nxt, applied) == d["decision_id"]
    # Written once: a second call, or a later write, does not replace the link.
    assert ledger.begin_attempt(conn, ids, nxt, {"executor.memory": "9g"}) == d["decision_id"]
    ledger.finish_attempt(conn, ids, nxt, {"cluster": "c1", "namespace": "spark",
                                           "uid": "uid-2", "name": "skew-agg-t2"},
                          "COMPLETED", 60.0, 0.0667, settings={"other": "1"})
    assert q(conn, """SELECT try_number, state, decision_id, settings, unit_uid, unit_name,
                             submitted_at IS NOT NULL, duration_s
                      FROM attempt ORDER BY try_number""") == [
        (1, "FAILED", None, {}, "uid-partitions_8-r1-t1", "partitions_8-r1-t1", True, 147.0),
        (2, "COMPLETED", d["decision_id"], {PARTITIONS: "200"}, "uid-2", "skew-agg-t2", True, 60.0)]
    assert outcome(conn, d["decision_id"]) == "succeeded"
    # A third attempt does not execute a decision that already has its attempt.
    assert ledger.begin_attempt(conn, ids, run_of(attempt=3), applied) is None


def test_an_escalation_is_not_carried_into_an_attempt(conn, evidence):
    run = run_of()
    fid, ids, cls, sug = fail(conn, evidence, run)
    decide(conn, fid, cls, sug, action="escalate")
    assert ledger.begin_attempt(conn, ids, run_of(attempt=2), {}) is None


def test_outcome_states(conn, evidence):
    """failed_same / failed_other come from the next attempt's failure; a result after
    the window, or none at all, is unobserved and not a result."""
    def chain(key, second, window=3600):
        run = run_of("orders", key)
        fid, ids, cls, sug = fail(conn, evidence, run, "commit_conflict")
        d, _ = decide(conn, fid, cls, sug, observe_window_s=window)
        nxt = run_of("orders", key, 2)
        ledger.begin_attempt(conn, ids, nxt, {})
        if second:
            fail(conn, evidence, nxt, second)
        return d["decision_id"], ids, nxt

    same, *_ = chain("same", "commit_conflict")
    other, *_ = chain("other", "s3_slowdown")
    # The window starts after the rule's delay (240s here), so it is set well before it.
    late, ids, nxt = chain("late", None, window=-3600)           # the window is already over
    ledger.finish_attempt(conn, ids, nxt, None, "COMPLETED")
    silent, *_ = chain("silent", None, window=-3600)
    waiting, *_ = chain("waiting", None)
    assert [outcome(conn, d) for d in (same, other, late, silent, waiting)] == [
        "failed_same", "failed_other", "unobserved", "pending", "pending"]
    assert ledger.close_unobserved(conn) == 1
    assert [outcome(conn, d) for d in (silent, waiting)] == ["unobserved", "pending"]
    # A final outcome is not rewritten by a later observation.
    fail(conn, evidence, run_of("orders", "same", 2), "commit_conflict")
    assert outcome(conn, same) == "failed_same"


def test_history_counts_only_results_once_per_run(conn, evidence):
    for key, second in (("a", None), ("b", None), ("c", "commit_conflict"), ("d", "s3_slowdown")):
        run, nxt = run_of("orders", key), run_of("orders", key, 2)
        fid, ids, cls, sug = fail(conn, evidence, run, "commit_conflict")
        decide(conn, fid, cls, sug)
        ledger.begin_attempt(conn, ids, nxt, {})
        if second:
            fail(conn, evidence, nxt, second)
        else:
            ledger.finish_attempt(conn, ids, nxt, None, "COMPLETED")
    fid, ids, cls, sug = fail(conn, evidence, run_of("orders", "e"), "commit_conflict")
    decide(conn, fid, cls, sug)                                  # pending: not counted
    fid2, _, cls2, sug2 = fail(conn, evidence, run_of("orders", "f"), "commit_conflict")
    decide(conn, fid2, cls2, sug2, action="escalate")            # not_run: not counted
    now = db_now(conn)
    assert ledger.history_counts(conn, ids.job_id, "commit_conflict", now) == {
        "retry_after": {"succeeded": 2, "failed_same": 1, "failed_other": 1}}
    assert ledger.history_counts(conn, ids.job_id, "commit_conflict", now, env="production") == {}
    # As known an hour ago: nothing had been observed yet.
    assert ledger.history_counts(conn, ids.job_id, "commit_conflict",
                                 now - datetime.timedelta(hours=1)) == {}


def test_precedents_are_counted_by_job_error_action_and_value(conn, evidence):
    """What a candidate's action did before: same job or other jobs, same action or the
    very same value, and never a result that was not yet observed."""
    runs = {}
    for job, key, second in (("orders", "a", None), ("orders", "b", None),
                             ("orders", "c", "commit_conflict"), ("orders", "d", "s3_slowdown"),
                             ("returns", "a", None)):
        run, nxt = run_of(job, key), run_of(job, key, 2)
        fid, ids, cls, sug = fail(conn, evidence, run, "commit_conflict")
        decide(conn, fid, cls, sug)
        ledger.begin_attempt(conn, ids, nxt, {})
        if second:
            fail(conn, evidence, nxt, second)
        else:
            ledger.finish_attempt(conn, ids, nxt, None, "COMPLETED")
        runs[job, key] = ids
    fid, ids, cls, sug = fail(conn, evidence, run_of("orders", "e"), "commit_conflict")
    decide(conn, fid, cls, sug)                                  # pending: not counted
    now = q(conn, "SELECT now()")[0][0]             # the clock the results were stamped by
    zero = {"succeeded": 0, "failed_same": 0, "failed_other": 0}
    mine = {"succeeded": 2, "failed_same": 1, "failed_other": 1}

    def got(candidate, ids=ids, at=now, **kw):
        return ledger.precedents(conn, ids.job_id, ids.job_run_id, "commit_conflict", candidate,
                                 at, **kw)

    rules_own = got({"kind": "retry_after", "delay_s": sug["delay_s"] + 31})   # jitter: same band
    assert rules_own == {
        "job_error_action": mine, "job_error_value": mine, "job_action": mine, "job_value": mine,
        "others_error_action": {**zero, "succeeded": 1},
        "others_error_value": {**zero, "succeeded": 1}, "run_value": zero}
    shorter = got({"kind": "retry_after", "delay_s": 120})       # same action, another value
    assert (shorter["job_error_action"], shorter["job_error_value"]) == (mine, zero)
    assert (shorter["others_error_action"]["succeeded"], shorter["others_error_value"]) == (1, zero)
    assert set(map(str, got({"kind": "retry"}).values())) == {str(zero)}        # another action
    # Asked for the run whose first re-run failed: that is this run's own record.
    assert got({"kind": "retry_after", "delay_s": 240}, ids=runs["orders", "c"])["run_value"] == {
        **zero, "failed_same": 1}
    # Another error type on the same job: only the scopes that ignore the error type.
    other = ledger.precedents(conn, ids.job_id, None, "s3_slowdown",
                              {"kind": "retry_after", "delay_s": 240}, now)
    assert (other["job_error_action"], other["job_action"], other["others_error_action"]) == (
        zero, mine, zero)
    assert got({"kind": "retry_after", "delay_s": 240}, env="production")["job_action"] == zero
    # As known an hour ago: nothing had been observed yet.
    before = got({"kind": "retry_after", "delay_s": 240}, at=now - datetime.timedelta(hours=1))
    assert set(map(str, before.values())) == {str(zero)}


def test_only_verified_overrides_reach_other_runs(conn, evidence):
    fid, a, cls, sug = fail(conn, evidence, run_of(key="A"))
    decide(conn, fid, cls, sug)
    b = ledger.ensure_run(conn, run_of(key="B"))
    assert settings(conn, a) == {PARTITIONS: "200"} and settings(conn, b) == {}
    assert ledger.mark_overrides_succeeded(conn, a) == 1
    assert ledger.mark_overrides_succeeded(conn, a) == 0
    assert settings(conn, b) == {PARTITIONS: "200"}
    [o] = ledger.read_overrides(conn, b)
    assert not o["own"] and o["from_failure_id"] == fid


def test_a_models_setting_is_not_promoted_without_review(conn, evidence):
    fid, a, cls, sug = fail(conn, evidence, run_of(key="A"))
    decide(conn, fid, cls, sug, decided_by="jev")
    assert ledger.mark_overrides_succeeded(conn, a) == 0
    with conn.cursor() as cur:
        cur.execute("UPDATE job_overrides SET reviewed_by = 'kim', reviewed_at = now()")
    conn.commit()
    assert ledger.mark_overrides_succeeded(conn, a) == 1


# ---------------------------------------------------------------- candidates, judgments

def test_candidates_and_judgments_are_stored_once(conn, evidence):
    fid, ids, cls, sug = fail(conn, evidence, run_of("orders", "r1"), "commit_conflict")
    cands = [{"candidate_key": "retry|||", "kind": "retry", "rule_id": 18,
              "rule_snapshot": {"action": "retry"}, "position": 1, "eligible": True},
             {"candidate_key": "retry_after|||120", "kind": "retry_after", "delay_s": 120,
              "rule_id": 18, "rule_snapshot": {"action": "retry"}, "position": 2,
              "eligible": False, "ineligible_reason": "re-run safety is 'unknown'"}]
    stored = ledger.store_candidates(conn, fid, cands)
    cands[0]["eligible"] = False                    # a candidate is never changed
    assert ledger.store_candidates(conn, fid, cands) == stored
    assert [(c["position"], c["kind"], c["eligible"], c["delay_s"]) for c in stored] == [
        (1, "retry", True, None), (2, "retry_after", False, 120)]
    policy = ledger.active_policy(conn, "commit_conflict")
    assert (policy["mode"], policy["t_accept"], policy["t_reject"]) == ("shadow", None, None)
    j = {"judge": "jev", "judge_version": "jev-test", "prompt_version": "v1",
         "policy_id": policy["policy_id"], "score": 0.8, "status": "ok",
         "context": {"candidate": {"kind": "retry"}}, "context_as_of": T0, "latency_ms": 180}
    cid = stored[0]["candidate_id"]
    assert ledger.get_judgment(conn, cid, "jev", "jev-test", "v1") is None
    ledger.store_judgment(conn, cid, j)
    ledger.store_judgment(conn, cid, {**j, "score": 0.1})       # asked twice: the first stays
    got = ledger.get_judgment(conn, cid, "jev", "jev-test", "v1")
    assert got["status"] == "ok" and got["score"] == pytest.approx(0.8)
    assert q(conn, "SELECT count(*), max(policy_id) FROM judgment") == [(1, policy["policy_id"])]
    d, _ = decide(conn, fid, cls, sug, candidate_id=cid, suggestion_id=cid,
                  policy_id=policy["policy_id"], mode="shadow")
    assert q(conn, "SELECT candidate_id, suggestion_id, decided_by, mode, policy_id FROM decision"
             ) == [(cid, cid, "rule", "shadow", policy["policy_id"])]


def test_a_policy_for_one_error_type_wins_over_all(conn):
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO cascade_policy (scope, t_reject, t_accept, mode, active)
                       VALUES ('commit_conflict', 0.2, 0.9, 'shadow', true)""")
    conn.commit()
    assert ledger.active_policy(conn, "commit_conflict")["t_accept"] == pytest.approx(0.9)
    assert ledger.active_policy(conn, "heap")["t_accept"] is None


# ---------------------------------------------------------------- write targets

ORDERS = {"kind": "iceberg_table", "identifier": "lake.sales.orders"}


def declare(conn, *jobs, safe="yes", outputs=None):
    return ledger.sync_outputs(conn, [
        {"scheduler": "airflow:test", "workflow_id": f"dag_{j}", "task_id": "run", "job": j,
         "outputs": outputs if outputs is not None else [{**ORDERS, "write_mode": "merge",
                                                          "rerun_safe": safe}]}
        for j in jobs])


def test_declared_outputs_and_rerun_safety(conn):
    # The clock the declarations are stamped by. This machine's clock can be a few
    # milliseconds ahead of the database's, which puts `before` after the change.
    now = lambda: q(conn, "SELECT clock_timestamp()")[0][0]
    ids = ledger.ensure_run(conn, run_of("writer_a", "r1"))
    assert ledger.rerun_safety(conn, ids.job_id, now()) == {"declared": False,
                                                           "rerun_safe": "unknown"}
    assert declare(conn, "writer_a", safe="unknown") == {"opened": 1, "closed": 0, "kept": 0}
    assert ledger.rerun_safety(conn, ids.job_id, now()) == {"declared": True,
                                                           "rerun_safe": "unknown"}
    before = now()
    assert declare(conn, "writer_a", safe="yes") == {"opened": 1, "closed": 1, "kept": 0}
    assert declare(conn, "writer_a", safe="yes") == {"opened": 0, "closed": 0, "kept": 1}
    assert ledger.rerun_safety(conn, ids.job_id, now())["rerun_safe"] == "yes"
    assert ledger.rerun_safety(conn, ids.job_id, before)["rerun_safe"] == "unknown"   # as it was
    # Every output must say yes; one 'no' decides.
    both = [{**ORDERS, "rerun_safe": "yes"},
            {"kind": "path", "identifier": "s3a://lake/export/", "rerun_safe": "unknown"}]
    declare(conn, "writer_a", outputs=both)
    assert ledger.rerun_safety(conn, ids.job_id, now())["rerun_safe"] == "unknown"
    both[1]["rerun_safe"] = "no"
    declare(conn, "writer_a", outputs=both)
    assert ledger.rerun_safety(conn, ids.job_id, now())["rerun_safe"] == "no"
    # Removed from the file: closed, not deleted.
    assert declare(conn)["closed"] == 2
    assert ledger.rerun_safety(conn, ids.job_id, now()) == {"declared": False,
                                                           "rerun_safe": "unknown"}
    assert q(conn, "SELECT count(*) FROM job_output")[0][0] >= 4


# ---------------------------------------------------------------- incidents

def conflict(conn, evidence, job, minutes, key="r1"):
    fid, *_ = fail(conn, evidence, run_of(job, key), "commit_conflict", minutes)
    return fid


def group(conn, fid):
    return ledger.group_commit_conflict(conn, fid, db_now(conn), 600)


def backdate(conn, when=T0 - datetime.timedelta(days=1)):
    """Declarations are made 'now'; the test failures happened at T0."""
    with conn.cursor() as cur:
        cur.execute("UPDATE job_output SET valid_from = %s", (when,))
    conn.commit()


def test_commit_conflicts_on_one_declared_target_become_one_incident(conn, evidence):
    declare(conn, "writer_a", "writer_b", "writer_c")
    backdate(conn)
    a = conflict(conn, evidence, "writer_a", 0)
    b = conflict(conn, evidence, "writer_b", 4)
    c = conflict(conn, evidence, "writer_c", 12)       # 12 min after a, 8 after b
    first = group(conn, a)
    assert (first["declared"], first["others"], first["incident_id"], first["alert"]) == (
        True, 0, None, False)                          # nothing before it: no group yet
    g = group(conn, b)
    assert (g["others"], g["writers"], g["members"], g["alert"]) == (1, 1, 2, True)
    assert g["confidence"] == pytest.approx(0.5)
    g3 = group(conn, c)                                # chained through b
    assert (g3["incident_id"], g3["others"], g3["members"], g3["alert"]) == (
        g["incident_id"], 1, 3, False)                 # one alert for the group
    assert group(conn, b)["alert"] is False and group(conn, b)["members"] == 3   # repeatable
    assert q(conn, "SELECT status, error_code, round(confidence::numeric, 3)::float8, opened_at, "
                   "alerted_at IS NOT NULL FROM incident") == [
        ("suspected", "commit_conflict", pytest.approx(0.667, abs=1e-3), T0, True)]
    assert sorted(r[0] for r in q(conn, "SELECT failure_id FROM incident_member")) == [a, b, c]
    assert ledger.get_decision(conn, b) is None


def test_grouping_looks_only_at_the_past(conn, evidence):
    declare(conn, "writer_a", "writer_b")
    backdate(conn)
    a = conflict(conn, evidence, "writer_a", 0)
    b = conflict(conn, evidence, "writer_b", 4)
    # a is judged late, after b was stored: b failed after a, so it is not a's past.
    assert group(conn, a)["others"] == 0
    # As of a moment before b had been collected, b does not exist for anyone.
    long_ago = datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc)
    assert ledger.group_commit_conflict(conn, b, long_ago, 600)["others"] == 0
    assert q(conn, "SELECT count(*) FROM incident") == [(0,)]


def test_no_group_outside_the_window_or_without_a_shared_declared_target(conn, evidence):
    declare(conn, "writer_a", "writer_b")
    backdate(conn)
    conflict(conn, evidence, "writer_a", 0)
    late = conflict(conn, evidence, "writer_b", 11)                    # 11 min later
    assert group(conn, late)["others"] == 0
    conflict(conn, evidence, "writer_a", 20, key="r2")
    same_job = conflict(conn, evidence, "writer_a", 21, key="r3")     # only its own earlier failure
    assert group(conn, same_job)["others"] == 0
    undeclared = conflict(conn, evidence, "writer_x", 21)
    g = group(conn, undeclared)
    assert (g["declared"], g["others"]) == (False, 0)
    other_cause, *_ = fail(conn, evidence, run_of("writer_b", "r9"), "s3_slowdown", 21)
    assert group(conn, other_cause)["others"] == 0                     # not a commit conflict
    assert q(conn, "SELECT count(*) FROM incident") == [(0,)]


def refused(conn, job, hours, key="path:/opt/app/credentials", code="permission_denied",
            cluster="af"):
    """Store a plain task's failure that points at a resource, `hours` after T0."""
    run = RunIdentity(job, f"r{hours}", 1, job_type="airflow_task", scheduler="airflow:test",
                      workflow_id="dag_checks", task_id=job)
    name = f"{job}-{hours}"
    ev = {"app_name": name, "run_id": name, "job_name": job, "state": "FAILED",
          "failed_at": (T0 + datetime.timedelta(hours=hours)).isoformat(),
          "config": {"conf": {}, "env": {}}, "unit": {"cluster": cluster, "namespace": "d", "uid": name},
          "resource": {"kind": "path", "value": key.split(":", 1)[1], "key": key} if key else None}
    cls = {"error_code": code, "failure_mode": None, "evidence": ["x"]}
    return ledger.store_failure(conn, ev, cls, {"action": "escalate"}, run,
                                ledger.ensure_run(conn, run))


def by_resource(conn, fid, window_s=86400):
    return ledger.group_by_resource(conn, fid, db_now(conn),
                                    window_s)


def test_failures_on_one_resource_become_one_incident_whoever_failed(conn):
    a = refused(conn, "check_a", 0)
    first = by_resource(conn, a)
    assert (first["resource_key"], first["others"], first["incident_id"]) == (
        "path:/opt/app/credentials", 0, None)          # alone: its own alert stands
    b = refused(conn, "check_b", 1)                    # another task, an hour later
    g = by_resource(conn, b)
    assert (g["others"], g["members"], g["alert"]) == (1, 2, False)
    assert g["confidence"] == pytest.approx(0.5)
    c = refused(conn, "check_a", 2)
    g3 = by_resource(conn, c)
    assert (g3["incident_id"], g3["members"], g3["alert"]) == (g["incident_id"], 3, False)
    assert by_resource(conn, b)["members"] == 3        # repeatable
    assert q(conn, "SELECT error_code, resource_key, dataset_id, status, opened_at, alerted_at "
                   "FROM incident") == [
        ("permission_denied", "path:/opt/app/credentials", None, "suspected", T0, T0)]
    assert sorted(r[0] for r in q(conn, "SELECT failure_id FROM incident_member")) == [a, b, c]
    assert q(conn, "SELECT count(*) FROM failures WHERE resource_key IS NOT NULL") == [(3,)]


def test_resource_groups_keep_apart_by_key_type_window_and_time(conn):
    a = refused(conn, "check_a", 0)
    other_key = refused(conn, "check_b", 1, key="path:/opt/app/other")
    other_type = refused(conn, "check_c", 1, code="service_unreachable")
    nothing = refused(conn, "check_d", 1, key=None)
    other_host = refused(conn, "check_e", 1, cluster="another-airflow")
    for fid in (other_key, other_type, nothing, other_host):
        assert by_resource(conn, fid)["incident_id"] is None
    late = refused(conn, "check_a", 30)                # 30 hours after a, window 24
    assert by_resource(conn, late)["others"] == 0
    assert by_resource(conn, a)["others"] == 0         # later failures are not a's past
    long_ago = datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc)
    again = refused(conn, "check_a", 31)
    assert ledger.group_by_resource(conn, again, long_ago, 86400)["others"] == 0
    assert q(conn, "SELECT count(*) FROM incident") == [(0,)]
    g = by_resource(conn, again)                       # late and again: a new incident
    assert (g["members"], q(conn, "SELECT opened_at FROM incident")) == (
        2, [(T0 + datetime.timedelta(hours=30),)])


def test_recurrences_count_earlier_runs_of_the_same_job_error_and_resource(conn):
    code = "service_unreachable"
    first = refused(conn, "watch", 0, code=code)
    assert ledger.recurrences(conn, first, db_now(conn), 86400) == 0
    refused(conn, "watch", 1, code=code)
    refused(conn, "watch", 2, code=code, key="path:/opt/app/other")     # another resource
    refused(conn, "watch", 3, code="permission_denied")                 # another error
    refused(conn, "other_watch", 3, code=code)                          # another job
    fourth = refused(conn, "watch", 4, code=code)
    assert ledger.recurrences(conn, fourth, db_now(conn), 86400) == 2            # runs 0 and 1
    assert ledger.recurrences(conn, fourth, db_now(conn), 4 * 3600) == 1         # run 0 is outside
    assert ledger.recurrences(conn, first, db_now(conn), 86400) == 0             # the past only
    long_ago = datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc)
    assert ledger.recurrences(conn, fourth, long_ago, 86400) == 0       # none had arrived


def test_an_incident_is_escalated_once(conn):
    a = refused(conn, "watch", 0, code="service_unreachable")
    b = refused(conn, "watch", 1, code="service_unreachable")
    inc = by_resource(conn, b)["incident_id"]
    assert ledger.escalate_incident(conn, inc, b) is True
    assert ledger.escalate_incident(conn, inc, a) is False
    assert q(conn, "SELECT escalated_failure_id, escalated_at IS NOT NULL FROM incident") == [
        (b, True)]


def test_a_job_without_a_resource_is_its_own_group(conn):
    fids = [refused(conn, "watch", h, key=None, code="http_read_timeout") for h in range(3)]
    refused(conn, "other_watch", 1, key=None, code="http_read_timeout")
    assert by_resource(conn, fids[2])["incident_id"] is None            # no key: not grouped
    g = ledger.group_by_resource(conn, fids[2], db_now(conn),
                                 86400, by_job=True)
    assert (g["members"], g["resource_key"].startswith("job:")) == (3, True)
    assert sorted(r[0] for r in q(conn, "SELECT failure_id FROM incident_member")) == fids


def test_a_target_declared_after_the_failure_does_not_group_it(conn, evidence):
    declare(conn, "writer_a", "writer_b")            # declared now; the failures are at T0
    conflict(conn, evidence, "writer_a", 0)
    b = conflict(conn, evidence, "writer_b", 4)
    assert group(conn, b) == {"declared": False, "others": 0, "writers": 0, "incident_id": None,
                              "members": 0, "confidence": None, "alert": False}
