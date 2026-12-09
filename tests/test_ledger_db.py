"""ledger.py against a real Postgres: the schema, the migration and the override SQL.

Skipped unless REMEDIATOR_TEST_DSN points at a database you can create schemas in, e.g.

    docker run -d --rm --name ledger-test -e POSTGRES_PASSWORD=t -p 127.0.0.1:55439:5432 postgres:17
    REMEDIATOR_TEST_DSN="host=127.0.0.1 port=55439 user=postgres password=t dbname=postgres" make test

Each test runs in its own throwaway schema, dropped afterwards.
"""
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
    _run(base, "03-ops-migrate-seams.sql", "02-ops-seed.sql")
    return base


def settings(conn, job, run_key):
    return {o["target_path"]: o["value"] for o in ledger.read_overrides(conn, job, run_key)}


def test_migration_keeps_old_rows_and_can_run_twice(base):
    with base.cursor() as cur:
        cur.execute("""INSERT INTO job_overrides (job_name, target_path, value, succeeded_at)
                       VALUES ('worked', 'executor.memory', '1g', now()),
                              ('pending', 'executor.memory', '640m', NULL)""")
    _run(base, "03-ops-migrate-seams.sql", "03-ops-migrate-seams.sql", "02-ops-seed.sql")
    assert settings(base, "worked", "any-run") == {"executor.memory": "1g"}
    assert settings(base, "pending", "any-run") == {}
    with base.cursor() as cur:
        cur.execute("SELECT count(*), count(*) FILTER (WHERE job_type = 'spark') FROM error_types")
        assert cur.fetchone() == (14, 14)
        cur.execute("SELECT count(*) FROM remediation_rules")
        assert cur.fetchone() == (15,)


def test_job_kind_accepts_only_batch_and_streaming(conn):
    import psycopg2
    with conn.cursor() as cur:
        cur.execute("INSERT INTO runs (run_id, job_name, job_kind) VALUES ('a', 'j', 'streaming')")
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute("INSERT INTO runs (run_id, job_name, job_kind) VALUES ('b', 'j', 'cron')")


def test_overrides_accumulate_within_a_run(conn):
    ledger.write_override(conn, "j", "A", "executor.memory", "640m", None)
    ledger.write_override(conn, "j", "A", "conf.spark.sql.shuffle.partitions", "400", None)
    ledger.write_override(conn, "j", "A", "executor.memory", "1g", None)       # next step
    assert settings(conn, "j", "A") == {"executor.memory": "1g",
                                        "conf.spark.sql.shuffle.partitions": "400"}


def test_only_verified_overrides_reach_other_runs(conn):
    ledger.write_override(conn, "j", "A", "executor.memory", "640m", None)
    assert settings(conn, "j", "B") == {}                    # run A never succeeded
    ledger.write_override(conn, "j", "B", "executor.memory", "1g", None)
    assert ledger.mark_overrides_succeeded(conn, "j", "B") == 1
    assert ledger.mark_overrides_succeeded(conn, "j", "B") == 0
    assert settings(conn, "j", "C") == {"executor.memory": "1g"}
    assert settings(conn, "other_job", "C") == {}
    ledger.write_override(conn, "j", "C", "executor.memory", "1280m", None)
    assert settings(conn, "j", "C") == {"executor.memory": "1280m"}    # this run's row wins
    assert settings(conn, "j", "D") == {"executor.memory": "1g"}       # C is not verified yet
    ledger.mark_overrides_succeeded(conn, "j", "C")
    assert settings(conn, "j", "D") == {"executor.memory": "1280m"}    # most recently verified


def test_failure_and_run_rows(conn, evidence):
    run = RunIdentity("skew_agg", "r1", 1, scheduler="airflow")
    ev = evidence("skew_agg")
    cls = SPARK.classify(ev)
    sug = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                        SPARK.current_value)
    assert (sug["suggest_path"], sug["suggest_to"]) == (PARTITIONS, "200")

    fid = ledger.store_failure(conn, ev, cls, sug, run, SPARK.store_details)
    assert fid and ledger.is_stored(conn, ev["app_name"])
    assert ledger.store_failure(conn, ev, cls, sug, run, SPARK.store_details) is None
    nxt = RunIdentity("skew_agg", "r1", 2, scheduler="airflow")
    assert ledger.previous_attempt(conn, run) is None
    assert ledger.previous_attempt(conn, nxt) == {
        "error_code": "skew_partition", "suggest_path": PARTITIONS, "suggest_to": "200"}
    assert ledger.previous_attempt(conn, RunIdentity("skew_agg", "other", 2)) is None

    ledger.record_run(conn, run, ev["app_name"], "FAILED", *SPARK.usage(ev))
    ledger.start_run(conn, nxt, "skew-agg-t2", {PARTITIONS: "200"}, fid)
    ledger.record_run(conn, nxt, "skew-agg-t2", "COMPLETED", 60.0, 0.0667)
    with conn.cursor() as cur:
        cur.execute("""SELECT attempt, state, parent_failure_id, applied_overrides,
                              submitted_by, job_type, job_kind
                       FROM runs WHERE run_key = 'r1' ORDER BY attempt""")
        assert cur.fetchall() == [
            (1, "FAILED", None, None, "airflow", "spark", "batch"),
            (2, "COMPLETED", fid, {PARTITIONS: "200"}, "airflow", "spark", "batch")]
        cur.execute("SELECT count(*) FROM failure_executors WHERE failure_id = %s", (fid,))
        assert cur.fetchone() == (2,)
        cur.execute("SELECT run_key, attempt, job_type, job_kind FROM failures")
        assert cur.fetchall() == [("r1", 1, "spark", "batch")]

    [row] = ledger.stored_failures(conn)
    assert SPARK.classify(row["raw"])["error_code"] == row["error_code"] == "skew_partition"
