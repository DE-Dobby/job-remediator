"""The ops database: failures, runs and overrides. All SQL lives here.

    failures        one row per failed attempt: evidence, classification, suggestion,
                    decision
    runs            one row per attempt: what it ran with and how it ended
    job_overrides   the changed settings a job's next attempt reads

Nothing here knows about a scheduler or a job type. An attempt is identified by a
RunIdentity (job, run_key, attempt); see core.py.
"""
from __future__ import annotations

import json
from typing import Callable

import psycopg2
import psycopg2.extras

from remediator import config


def connect():
    """Open a connection to the ops database (see config for the settings)."""
    user, password = config.db_credentials()
    return psycopg2.connect(host=config.DB_HOST, port=config.DB_PORT, dbname=config.DB_NAME,
                            user=user, password=password)


def _json(v) -> str | None:
    return json.dumps(v, ensure_ascii=False) if v else None


# ---------------------------------------------------------------- failures

def store_failure(conn, ev: dict, cls: dict, sug: dict, run=None,
                  details: Callable | None = None, job_type: str = "spark") -> int | None:
    """Store a failure and its job-type detail rows in one transaction.

    Args:
        conn: Postgres connection to the ops database.
        ev: the job type's collect() output.
        cls: the job type's classify() output.
        sug: the suggestion (rules.suggest output).
        run: the RunIdentity of the attempt, or None when no scheduler is involved
            (a failure classified by hand from the CLI).
        details: the job type's store_details(cur, failure_id, ev), for its own tables.
        job_type: used when run is None.

    Returns:
        The new failure_id, or None if this app_name was already stored.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO failures (app_name, run_id, job_name, failed_at, state, error_code,
                                  failure_mode, error_class, error_text, evidence, config,
                                  rule_id, suggest_path, suggest_from, suggest_to,
                                  no_suggest_reason, raw, run_key, attempt, job_type, job_kind,
                                  action, delay_s)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (app_name) DO NOTHING RETURNING failure_id""",
            (ev["app_name"], ev["run_id"], run.job if run else ev["job_name"],
             ev["failed_at"], ev["state"],
             cls["error_code"], cls["failure_mode"], cls.get("error_class"),
             cls.get("error_text"), cls["evidence"],
             json.dumps(ev["config"], ensure_ascii=False),
             sug.get("rule_id"), sug.get("suggest_path"), sug.get("suggest_from"),
             sug.get("suggest_to"), sug.get("no_suggest_reason"),
             json.dumps(ev, ensure_ascii=False),
             run.run_key if run else None, run.attempt if run else None,
             run.job_type if run else job_type, run.job_kind if run else "batch",
             sug.get("action"), sug.get("delay_s")))
        row = cur.fetchone()
        if row is None:
            conn.rollback()
            return None
        fid = row[0]
        if details:
            details(cur, fid, ev)
    conn.commit()
    return fid


def is_stored(conn, app_name: str) -> bool:
    """Return True if a failure with this app_name is already stored."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM failures WHERE app_name = %s", (app_name,))
        return cur.fetchone() is not None


def previous_attempt(conn, run) -> dict | None:
    """Return the cause and suggestion of the previous attempt in the same run.

    Scoped to this run on purpose. Looking at the job's whole history would stop the
    very first attempt as a "repeat" whenever an older run had the same cause.
    """
    if run.attempt <= 1:
        return None
    with conn.cursor() as cur:
        cur.execute("""SELECT error_code, suggest_path, suggest_to, failure_id FROM failures
                       WHERE job_name = %s AND run_key = %s AND attempt = %s
                       ORDER BY collected_at DESC LIMIT 1""",
                    (run.job, run.run_key, run.attempt - 1))
        row = cur.fetchone()
    if not row:
        return None
    return {"error_code": row[0], "suggest_path": row[1], "suggest_to": row[2],
            "failure_id": row[3]}


def record_decision(conn, app_name: str, decision: str, reason: str) -> None:
    """Write what judge() did with a stored failure: the action taken, or 'escalate'.

    Kept apart from the rule's own action (failures.action): a stop condition turns a
    retry or an adjustment into an escalation, and both facts are worth keeping.
    """
    with conn.cursor() as cur:
        cur.execute("UPDATE failures SET decision = %s, decision_reason = %s "
                    "WHERE app_name = %s", (decision, reason, app_name))
    conn.commit()


def asis_retries(conn, run) -> int:
    """Return how many earlier attempts of this run were re-run without any change."""
    with conn.cursor() as cur:
        cur.execute("""SELECT count(*) FROM failures
                       WHERE job_name = %s AND run_key = %s AND attempt < %s
                         AND decision IN ('retry', 'retry_after')""",
                    (run.job, run.run_key, run.attempt))
        return cur.fetchone()[0]


def stored_failures(conn) -> list[dict]:
    """Return every stored failure with its raw signals, oldest first."""
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("""SELECT failure_id, app_name, job_type, error_code, failure_mode,
                              action, suggest_to, evidence, no_suggest_reason, raw
                       FROM failures ORDER BY failure_id""")
        return [dict(r) for r in cur.fetchall()]


def update_classification(conn, failure_id: int, cls: dict, sug: dict) -> None:
    """Write a re-classification back to a stored failure."""
    with conn.cursor() as cur:
        cur.execute("""UPDATE failures SET error_code=%s, failure_mode=%s,
                       error_class=%s, error_text=%s,
                       evidence=%s, rule_id=%s, suggest_path=%s, suggest_from=%s,
                       suggest_to=%s, no_suggest_reason=%s, action=%s, delay_s=%s
                       WHERE failure_id=%s""",
                    (cls["error_code"], cls["failure_mode"],
                     cls.get("error_class"), cls.get("error_text"), cls["evidence"],
                     sug.get("rule_id"), sug.get("suggest_path"),
                     sug.get("suggest_from"), sug.get("suggest_to"),
                     sug.get("no_suggest_reason"), sug.get("action"), sug.get("delay_s"),
                     failure_id))
    conn.commit()


# ---------------------------------------------------------------- overrides

def read_overrides(conn, job: str, run_key: str) -> list[dict]:
    """Return the settings an attempt of this run should apply, one per target_path.

    Two kinds of row apply: verified ones (an earlier run of the job succeeded with
    them) and the ones this run's own judgments wrote. For one target_path this run's
    row wins, then the most recently verified.

    A pending row from another run is never applied: that run stopped or failed, so
    its value was not shown to work.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (target_path)
                   target_path, value, from_failure_id, run_key, succeeded_at
            FROM job_overrides
            WHERE job_name = %s AND (run_key = %s OR succeeded_at IS NOT NULL)
            ORDER BY target_path, (run_key = %s) DESC, succeeded_at DESC NULLS LAST""",
                    (job, run_key, run_key))
        rows = cur.fetchall()
    return [{"target_path": r[0], "value": r[1], "from_failure_id": r[2],
             "run_key": r[3], "succeeded_at": r[4]} for r in rows]


def write_override(conn, job: str, run_key: str, path: str, value: str,
                   failure_id: int | None) -> None:
    """Record one changed setting for the later attempts of this run.

    Settings accumulate: a second lever adds a row and the first one stays. Moving the
    same lever another step updates this run's row for it.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO job_overrides (job_name, target_path, run_key, value, from_failure_id)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (job_name, target_path, run_key) DO UPDATE
              SET value = EXCLUDED.value, from_failure_id = EXCLUDED.from_failure_id,
                  created_at = now(), succeeded_at = NULL""",
                    (job, path, run_key, value, failure_id))
    conn.commit()


def mark_overrides_succeeded(conn, job: str, run_key: str) -> int:
    """Mark this run's overrides as verified: the run succeeded with them.

    Verified rows are kept, not deleted: removing them would make the next scheduled
    run fail the same way. They stay until a human folds the values into the job.

    Returns:
        How many overrides were verified.
    """
    with conn.cursor() as cur:
        cur.execute("UPDATE job_overrides SET succeeded_at = now() "
                    "WHERE job_name = %s AND run_key = %s AND succeeded_at IS NULL",
                    (job, run_key))
        n = cur.rowcount
    conn.commit()
    return n


# ---------------------------------------------------------------- runs

def start_run(conn, run, run_id: str, applied: dict | None,
              parent_failure_id: int | None) -> None:
    """Record what an attempt ran with. The outcome is filled in by record_run.

    Args:
        run: the attempt's RunIdentity.
        run_id: unique id of the attempt; for Spark, the SparkApplication name.
        applied: the override settings it was submitted with.
        parent_failure_id: the failure this attempt responds to, i.e. the one whose
            judgment produced the newest setting it applies.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO runs (run_id, job_name, app_name, applied_overrides, run_key,
                              attempt, parent_failure_id, state, submitted_by,
                              job_type, job_kind)
            VALUES (%s,%s,%s,%s,%s,%s,%s,'SUBMITTED',%s,%s,%s)
            ON CONFLICT (run_id) DO UPDATE
              SET applied_overrides = EXCLUDED.applied_overrides,
                  run_key = EXCLUDED.run_key, attempt = EXCLUDED.attempt,
                  parent_failure_id = EXCLUDED.parent_failure_id""",
                    (run_id, run.job, run_id, _json(applied), run.run_key, run.attempt,
                     parent_failure_id, run.scheduler, run.job_type, run.job_kind))
    conn.commit()


def record_run(conn, run, run_id: str, state: str, duration_s: float | None,
               core_hours: float | None) -> None:
    """Fill in an attempt's outcome: state, duration and core-hours.

    What it was submitted with (applied_overrides, parent_failure_id) is start_run's
    to write and is left alone here.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO runs (run_id, job_name, app_name, run_key, attempt, state,
                              duration_s, core_hours, submitted_by, job_type, job_kind)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (run_id) DO UPDATE
              SET state = EXCLUDED.state, duration_s = EXCLUDED.duration_s,
                  core_hours = EXCLUDED.core_hours""",
                    (run_id, run.job, run_id, run.run_key, run.attempt, state,
                     duration_s, core_hours, run.scheduler, run.job_type, run.job_kind))
    conn.commit()
