"""The ops database. All SQL lives here. See docs/ontology.md for the model.

    job, job_run, attempt   identity: internal keys, with the external ids they came from
    failures, signals       one row per failed unit, and its facts under fixed keys
    candidate, judgment     the concrete actions for a failure and what each judge said
    decision, outcome       what was decided (insert only) and what followed
    job_overrides           the changed settings a job's next attempt reads
    override_stepdown       each time a kept setting was tried one step lower
    dataset, job_output     declared write targets and their re-run safety
    incident                an inferred group of failures, for one alert instead of N

Nothing here knows about a scheduler or a job type. An attempt is identified by a
RunIdentity (core.py); ensure_run() turns it into the internal ids every other call
takes. Each function commits on its own, and no transaction is left open: a model is
called between calls, never inside one.
"""
from __future__ import annotations

import dataclasses
import datetime
import json
from typing import Callable

import psycopg2
import psycopg2.extras

from remediator import config

RESULTS = ("succeeded", "failed_same", "failed_other")   # the only outcome states counted
_INCIDENT_LOCK = 4242                                    # advisory lock namespace


def connect():
    """Open a connection to the ops database (see config for the settings)."""
    if config.DB_DSN:
        return psycopg2.connect(config.DB_DSN, connect_timeout=config.DB_CONNECT_TIMEOUT_S)
    user, password = config.db_credentials()
    return psycopg2.connect(host=config.DB_HOST, port=config.DB_PORT, dbname=config.DB_NAME,
                            user=user, password=password,
                            connect_timeout=config.DB_CONNECT_TIMEOUT_S)


def now(conn) -> datetime.datetime:
    """Return the database's clock. Rows are stamped by it (collected_at, decided_at), so
    a judgment's "as of" has to be read from it too: this machine's clock can be behind,
    and then a failure stored a moment ago looks like it has not arrived yet."""
    with conn.cursor() as cur:
        cur.execute("SELECT clock_timestamp()")
        at = cur.fetchone()[0]
    conn.commit()
    return at


def _json(v) -> str | None:
    return json.dumps(v, ensure_ascii=False) if v is not None else None


@dataclasses.dataclass(frozen=True)
class Ids:
    """Internal keys of the job and the run a RunIdentity names."""

    job_id: int
    job_run_id: int


def unit_of(ev: dict) -> tuple[str, str, str]:
    """Return the (cluster, namespace, uid) of the unit an evidence dict describes.

    Evidence without a uid (collected before the collector read it) falls back to the
    name, marked as such: a name can be reused, a uid cannot.
    """
    u = ev.get("unit") or {}
    return (u.get("cluster") or "", u.get("namespace") or "",
            u.get("uid") or f"name:{ev['app_name']}")


# ---------------------------------------------------------------- identity

def _job_id(cur, scheduler: str, workflow_id: str, task_id: str, job_name: str,
            job_type: str = "spark", job_kind: str = "batch") -> int:
    cur.execute("""
        INSERT INTO job (scheduler, workflow_id, task_id, job_name, job_type, job_kind)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (scheduler, workflow_id, task_id) DO UPDATE SET job_name = EXCLUDED.job_name
        RETURNING job_id""", (scheduler, workflow_id, task_id, job_name, job_type, job_kind))
    return cur.fetchone()[0]


def ensure_run(conn, run) -> Ids:
    """Return the internal ids of a run's job and run, creating the rows if needed.

    Raises:
        ValueError: if the run has no external run id. Such an attempt gets no row: it
            would share history and overrides with every other one like it.
    """
    if not run.identified:
        raise ValueError("a run without an external run id has no identity")
    with conn.cursor() as cur:
        job_id = _job_id(cur, run.scheduler, run.workflow_id, run.task_id or run.job,
                         run.job, run.job_type, run.job_kind)
        cur.execute("""
            INSERT INTO job_run (job_id, external_run_id, map_index, interval_start, interval_end)
            VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT (job_id, external_run_id, map_index) DO UPDATE
              SET interval_start = COALESCE(job_run.interval_start, EXCLUDED.interval_start),
                  interval_end   = COALESCE(job_run.interval_end, EXCLUDED.interval_end)
            RETURNING job_run_id""",
                    (job_id, run.run_key, run.map_index, run.interval_start, run.interval_end))
        ids = Ids(job_id, cur.fetchone()[0])
    conn.commit()
    return ids


# ---------------------------------------------------------------- attempts

def begin_attempt(conn, ids: Ids, run, settings: dict) -> int | None:
    """Record an attempt at submit: what it is submitted with and the decision it executes.

    The decision is the newest one of this run that asked for a re-run and that no
    attempt executes yet. Its id, the settings and the submit time are written once; a
    repeated call leaves them alone.

    Returns:
        The decision_id this attempt executes, or None (a first attempt, or the previous
        failure was never judged).
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT d.decision_id
            FROM decision d
            JOIN failures f ON f.failure_id = d.failure_id
            JOIN attempt  a ON a.attempt_id = f.attempt_id
            WHERE a.job_run_id = %s AND a.generation = %s AND a.try_number < %s
              AND d.action <> 'escalate'
              AND NOT EXISTS (SELECT 1 FROM attempt x WHERE x.decision_id = d.decision_id)
            ORDER BY a.try_number DESC, d.decision_id DESC LIMIT 1""",
                    (ids.job_run_id, run.generation, run.attempt))
        row = cur.fetchone()
        cur.execute("""
            INSERT INTO attempt (job_run_id, try_number, generation, decision_id, settings,
                                 submitted_at, state)
            VALUES (%s,%s,%s,%s,%s, now(), 'SUBMITTED')
            ON CONFLICT (job_run_id, try_number, generation) DO UPDATE
              SET decision_id  = COALESCE(attempt.decision_id, EXCLUDED.decision_id),
                  settings     = COALESCE(attempt.settings, EXCLUDED.settings),
                  submitted_at = COALESCE(attempt.submitted_at, EXCLUDED.submitted_at)
            RETURNING decision_id""",
                    (ids.job_run_id, run.attempt, run.generation, row[0] if row else None,
                     _json(settings or {})))
        decision_id = cur.fetchone()[0]
    conn.commit()
    return decision_id


def _observe(cur, decision_id: int | None, status_sql: str, params: tuple = ()) -> None:
    """Make a pending outcome final. A result that arrives after the observation window
    is 'unobserved', not a result; an outcome that is already final is left alone."""
    if decision_id is None:
        return
    cur.execute(f"""
        UPDATE outcome o
        SET status = CASE WHEN o.observe_until IS NOT NULL AND now() > o.observe_until
                          THEN 'unobserved' ELSE {status_sql} END,
            observed_at = now(), output_check = COALESCE((
                SELECT CASE WHEN to_jsonb(a)->'verification'->>'result' = 'complete'
                            THEN 'passed' ELSE 'failed' END
                FROM attempt a WHERE a.decision_id=o.decision_id
                AND to_jsonb(a)->>'verification' IS NOT NULL LIMIT 1), 'none')
        FROM decision d
        WHERE d.decision_id = o.decision_id AND o.decision_id = %s AND o.status = 'pending'""",
                (*params, decision_id))


def finish_attempt(conn, ids: Ids, run, unit: dict | None, state: str,
                   duration_s: float | None = None, core_hours: float | None = None,
                   settings: dict | None = None) -> None:
    """Record how an attempt ended, and the unit it submitted.

    A COMPLETED attempt makes the outcome of the decision it executes 'succeeded'. A
    failed attempt's outcome is set when its failure is stored (store_failure), which
    knows what it failed with.

    Args:
        unit: {cluster, namespace, uid, name} of the submitted unit; any may be missing.
        settings: used only if begin_attempt never ran for this attempt.
    """
    unit = unit or {}
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO attempt (job_run_id, try_number, generation, settings, unit_cluster,
                                 unit_namespace, unit_uid, unit_name, state, ended_at,
                                 duration_s, core_hours)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s, now(), %s,%s)
            ON CONFLICT (job_run_id, try_number, generation) DO UPDATE
              SET settings       = COALESCE(attempt.settings, EXCLUDED.settings),
                  unit_cluster   = COALESCE(EXCLUDED.unit_cluster, attempt.unit_cluster),
                  unit_namespace = COALESCE(EXCLUDED.unit_namespace, attempt.unit_namespace),
                  unit_uid       = COALESCE(EXCLUDED.unit_uid, attempt.unit_uid),
                  unit_name      = COALESCE(EXCLUDED.unit_name, attempt.unit_name),
                  state          = EXCLUDED.state,
                  ended_at       = COALESCE(attempt.ended_at, EXCLUDED.ended_at),
                  duration_s     = COALESCE(EXCLUDED.duration_s, attempt.duration_s),
                  core_hours     = COALESCE(EXCLUDED.core_hours, attempt.core_hours)
            RETURNING decision_id""",
                    (ids.job_run_id, run.attempt, run.generation, _json(settings),
                     unit.get("cluster"), unit.get("namespace"), unit.get("uid"),
                     unit.get("name"), state, duration_s, core_hours))
        decision_id = cur.fetchone()[0]
        if state == "COMPLETED":
            _observe(cur, decision_id, "'succeeded'")
    conn.commit()


def close_unobserved(conn) -> int:
    """Close pending outcomes whose observation window has passed, as 'unobserved'.

    Returns:
        How many outcomes were closed.
    """
    with conn.cursor() as cur:
        cur.execute("""UPDATE outcome SET status = 'unobserved', observed_at = now()
                       WHERE status = 'pending' AND observe_until < now()""")
        n = cur.rowcount
    conn.commit()
    return n


# ---------------------------------------------------------------- failures

def store_failure(conn, ev: dict, cls: dict, sug: dict, run=None, ids: Ids | None = None,
                  details: Callable | None = None, job_type: str = "spark",
                  signals: list[tuple] | None = None,
                  classifier_ver: str | None = None) -> int:
    """Store a failure with its detail rows and signals in one transaction.

    The failure is keyed by the unit that failed, so storing it twice changes nothing
    and returns the same id. If the attempt executed a decision, that decision's
    outcome becomes failed_same or failed_other here.

    Args:
        ev: the job type's collect() output.
        cls: the job type's classify() output.
        sug: the rule's suggestion (rules.choose output).
        run, ids: the attempt and its internal ids. Both None when no scheduler is
            involved (the CLI): the failure is stored with attempt_id NULL, so it is
            never decided on and never counted in outcomes.
        details: the job type's store_details(cur, failure_id, ev), for its own tables.
        job_type: used when run is None.
        signals: (key, kind, value, source) rows from the job type's fixed vocabulary.
        classifier_ver: version of the classifier that produced cls.

    Returns:
        The failure_id, new or existing.
    """
    cluster, namespace, uid = unit_of(ev)
    with conn.cursor() as cur:
        attempt_id = executed = None
        if ids:
            cur.execute("""
                INSERT INTO attempt (job_run_id, try_number, generation, unit_cluster,
                                     unit_namespace, unit_uid, unit_name, state)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (job_run_id, try_number, generation) DO UPDATE
                  SET unit_cluster = EXCLUDED.unit_cluster,
                      unit_namespace = EXCLUDED.unit_namespace,
                      unit_uid = EXCLUDED.unit_uid, unit_name = EXCLUDED.unit_name,
                      state = EXCLUDED.state
                RETURNING attempt_id, decision_id""",
                        (ids.job_run_id, run.attempt, run.generation, cluster, namespace,
                         uid, ev["app_name"], ev["state"]))
            attempt_id, executed = cur.fetchone()
        cur.execute("""
            INSERT INTO failures (app_name, run_id, job_name, failed_at, state, error_code,
                                  failure_mode, error_class, error_text, evidence, config,
                                  rule_id, suggest_path, suggest_from, suggest_to,
                                  no_suggest_reason, raw, run_key, attempt, job_type, job_kind,
                                  action, delay_s, job_id, job_run_id, attempt_id,
                                  unit_cluster, unit_namespace, unit_uid, classifier_ver,
                                  resource_key)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                    %s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (unit_cluster, unit_namespace, unit_uid) DO NOTHING
            RETURNING failure_id""",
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
             sug.get("action"), sug.get("delay_s"),
             ids.job_id if ids else None, ids.job_run_id if ids else None, attempt_id,
             cluster, namespace, uid, classifier_ver,
             (ev.get("resource") or {}).get("key")))
        row = cur.fetchone()
        if row:
            fid = row[0]
            if details:
                details(cur, fid, ev)
            if signals:
                cur.executemany("""INSERT INTO signals (failure_id, key, kind, value, source)
                                   VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                                [(fid, *s) for s in signals])
        else:
            cur.execute("""SELECT failure_id FROM failures
                           WHERE unit_cluster = %s AND unit_namespace = %s AND unit_uid = %s""",
                        (cluster, namespace, uid))
            fid = cur.fetchone()[0]
            if ids:
                # Stored earlier from outside (the CLI); now it matches exactly one attempt.
                cur.execute("""UPDATE failures
                               SET job_id = %s, job_run_id = %s, attempt_id = %s,
                                   job_name = %s, run_key = %s, attempt = %s
                               WHERE failure_id = %s AND attempt_id IS NULL""",
                            (ids.job_id, ids.job_run_id, attempt_id, run.job, run.run_key,
                             run.attempt, fid))
        _observe(cur, executed,
                 "CASE WHEN d.error_code = %s AND d.failure_mode IS NOT DISTINCT FROM %s "
                 "THEN 'failed_same' ELSE 'failed_other' END",
                 (cls["error_code"], cls["failure_mode"]))
    conn.commit()
    return fid


def attempt_has_failure(conn, ids: Ids, run) -> bool:
    """Return True if a failure of this attempt is already stored."""
    with conn.cursor() as cur:
        cur.execute("""SELECT 1 FROM failures f JOIN attempt a ON a.attempt_id = f.attempt_id
                       WHERE a.job_run_id = %s AND a.generation = %s AND a.try_number = %s""",
                    (ids.job_run_id, run.generation, run.attempt))
        return cur.fetchone() is not None


def unit_records(conn, cluster: str, uids: list[str]) -> dict:
    """Say what the ledger holds about units, for core.cleanup.

    Returns:
        {(namespace, uid): {failure_id, decision_id, attempt_state}} for each unit of
        `cluster` it knows: the failure stored for it and the decision made on that,
        and the state of the attempt that submitted it. Each may be None.
    """
    out: dict = {}
    blank = {"failure_id": None, "decision_id": None, "attempt_state": None}
    with conn.cursor() as cur:
        cur.execute("""SELECT f.unit_namespace, f.unit_uid, f.failure_id, d.decision_id
                       FROM failures f LEFT JOIN decision d USING (failure_id)
                       WHERE f.unit_cluster = %s AND f.unit_uid = ANY(%s)""", (cluster, uids))
        for namespace, uid, failure_id, decision_id in cur.fetchall():
            out[(namespace, uid)] = {**blank, "failure_id": failure_id,
                                     "decision_id": decision_id}
        cur.execute("""SELECT unit_namespace, unit_uid, state FROM attempt
                       WHERE unit_cluster = %s AND unit_uid = ANY(%s)""", (cluster, uids))
        for namespace, uid, state in cur.fetchall():
            out.setdefault((namespace, uid), dict(blank))["attempt_state"] = state
    conn.commit()
    return out


def previous_attempt(conn, ids: Ids, run) -> dict | None:
    """Return the cause and suggestion of the previous attempt in the same run.

    Scoped to this run on purpose. Looking at the job's whole history would stop the
    very first attempt as a "repeat" whenever an older run had the same cause.
    """
    if run.attempt <= 1:
        return None
    with conn.cursor() as cur:
        cur.execute("""SELECT f.error_code, f.suggest_path, f.suggest_to, f.failure_id
                       FROM failures f JOIN attempt a ON a.attempt_id = f.attempt_id
                       WHERE a.job_run_id = %s AND a.generation = %s AND a.try_number = %s
                       ORDER BY f.collected_at DESC LIMIT 1""",
                    (ids.job_run_id, run.generation, run.attempt - 1))
        row = cur.fetchone()
    if not row:
        return None
    return {"error_code": row[0], "suggest_path": row[1], "suggest_to": row[2],
            "failure_id": row[3]}


def asis_retries(conn, ids: Ids, run) -> int:
    """Return how many earlier attempts of this run were re-run without any change."""
    with conn.cursor() as cur:
        cur.execute("""SELECT count(*)
                       FROM decision d
                       JOIN failures f ON f.failure_id = d.failure_id
                       JOIN attempt  a ON a.attempt_id = f.attempt_id
                       WHERE a.job_run_id = %s AND a.generation = %s AND a.try_number < %s
                         AND (d.action IN ('retry', 'retry_after') OR
                              (d.action='escalate' AND EXISTS (SELECT FROM rerun_claim rc
                                   WHERE rc.decision_id=d.decision_id)))""",
                    (ids.job_run_id, run.generation, run.attempt))
        return cur.fetchone()[0]


def stored_failures(conn) -> list[dict]:
    """Return every stored failure with its raw signals, oldest first. original_value
    is what its decision took as the setting's original value, if it was decided."""
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("""SELECT f.failure_id, f.app_name, f.job_type, f.error_code,
                              f.failure_mode, f.action, f.suggest_path, f.suggest_to,
                              f.evidence, f.no_suggest_reason, f.raw, d.original_value,
                              f.job_id, f.job_run_id
                       FROM failures f LEFT JOIN decision d USING (failure_id)
                       ORDER BY f.failure_id""")
        return [dict(r) for r in cur.fetchall()]


def update_classification(conn, failure_id: int, cls: dict, sug: dict,
                          classifier_ver: str | None = None) -> None:
    """Write a re-classification back to a stored failure, with the classifier version.

    Candidates and the decision keep what they were made on (decision.error_code).
    """
    with conn.cursor() as cur:
        cur.execute("""UPDATE failures SET error_code=%s, failure_mode=%s,
                       error_class=%s, error_text=%s,
                       evidence=%s, rule_id=%s, suggest_path=%s, suggest_from=%s,
                       suggest_to=%s, no_suggest_reason=%s, action=%s, delay_s=%s,
                       classifier_ver=%s
                       WHERE failure_id=%s""",
                    (cls["error_code"], cls["failure_mode"],
                     cls.get("error_class"), cls.get("error_text"), cls["evidence"],
                     sug.get("rule_id"), sug.get("suggest_path"),
                     sug.get("suggest_from"), sug.get("suggest_to"),
                     sug.get("no_suggest_reason"), sug.get("action"), sug.get("delay_s"),
                     classifier_ver, failure_id))
    conn.commit()


# ---------------------------------------------------------------- overrides

def read_overrides(conn, ids: Ids, before_failure_id: int | None = None) -> list[dict]:
    """Return the settings an attempt of this run should apply, one per target_path.

    before_failure_id: only rows that a failure older than this one wrote (or no failure):
    the settings in effect when that failure was judged, for replaying it.

    Two kinds of row apply: verified ones (an earlier run of the job succeeded with
    them) and the ones this run's own decisions wrote. For one target_path this run's
    row wins, then the most recently verified.

    A pending row from another run is never applied: that run stopped or failed, so
    its value was not shown to work. `own` says the row is this run's.
    `original_value` is what the job had before the setting was first changed.

    A verified row also says what is needed to re-test it (core.overrides_for):
    successes, held, expires_at, `expired`, the error type it came from and `rule`, the
    rule that set it (None if that rule is gone or moves another setting now). An
    expired row is still returned: its value applies until a step back has completed.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (o.target_path)
                   o.target_path, o.value, o.from_failure_id, o.job_run_id, o.succeeded_at,
                   o.decision_id, o.original_value, o.override_id, o.successes, o.held,
                   o.expires_at, COALESCE(o.expires_at <= now(), false), f.error_code,
                   r.rule_id, r.direction, r.steps, r.step_by
            FROM job_overrides o
            LEFT JOIN failures f ON f.failure_id = o.from_failure_id
            LEFT JOIN remediation_rules r ON r.rule_id = f.rule_id
                                         AND r.target_path = o.target_path
            WHERE o.job_id = %s AND (o.job_run_id = %s OR o.succeeded_at IS NOT NULL)
              AND (%s::bigint IS NULL OR o.from_failure_id IS NULL OR o.from_failure_id < %s)
            ORDER BY o.target_path, (o.job_run_id = %s) DESC, o.succeeded_at DESC NULLS LAST""",
                    (ids.job_id, ids.job_run_id, before_failure_id, before_failure_id,
                     ids.job_run_id))
        rows = cur.fetchall()
    conn.commit()
    return [{"target_path": r[0], "value": r[1], "from_failure_id": r[2],
             "own": r[3] == ids.job_run_id, "succeeded_at": r[4], "decision_id": r[5],
             "original_value": r[6], "override_id": r[7], "successes": r[8], "held": r[9],
             "expires_at": r[10], "expired": r[11], "error_code": r[12],
             "rule": ({"rule_id": r[13], "direction": r[14], "steps": r[15], "step_by": r[16]}
                      if r[13] is not None else None)}
            for r in rows]


def mark_overrides_succeeded(conn, ids: Ids) -> int:
    """Mark this run's overrides as verified: the run succeeded with them.

    Verified rows are kept, not deleted: removing them would make the next scheduled
    run fail the same way. They stay until a human folds the values into the job, or
    until a step back toward the original value has completed (end_stepdown). Each gets
    the time it is next re-tested (expires_at, from REMEDIATOR_OVERRIDE_TTL_DAYS).

    A setting that came from a model's decision is not verified by a success alone: it
    stays with its own run until a person has reviewed it (reviewed_at).

    Returns:
        How many overrides were verified.
    """
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE job_overrides o
            SET succeeded_at = now(), successes = 0, held = false,
                expires_at = now() + make_interval(secs => %s)
            WHERE o.job_id = %s AND o.job_run_id = %s AND o.succeeded_at IS NULL
              AND (o.reviewed_at IS NOT NULL OR o.decision_id IS NULL
                   OR EXISTS (SELECT 1 FROM decision d WHERE d.decision_id = o.decision_id
                                AND d.decided_by = 'rule'))""",
                    (_ttl_s(), ids.job_id, ids.job_run_id))
        n = cur.rowcount
    conn.commit()
    return n


def _ttl_s() -> float | None:
    """Seconds until a kept override is re-tested, or None for never."""
    return config.OVERRIDE_TTL_DAYS * 86400 if config.OVERRIDE_TTL_DAYS > 0 else None


def tally_run(conn, ids: Ids, settings: dict, succeeded: bool) -> None:
    """Count an ended attempt on the kept overrides it ran with.

    A kept override counts the runs in a row that completed with it: one more after a
    success, none after a failure. Only the row in effect for a setting is counted, and
    only if the attempt was submitted with exactly its value: this run's own overrides
    and a value being tried one step lower are not it.
    """
    if not settings:
        return
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE job_overrides o
            SET successes = CASE WHEN %s THEN o.successes + 1 ELSE 0 END
            WHERE o.override_id IN (
                    SELECT DISTINCT ON (k.target_path) k.override_id
                    FROM job_overrides k
                    WHERE k.job_id = %s AND k.succeeded_at IS NOT NULL
                    ORDER BY k.target_path, k.succeeded_at DESC)
              AND o.job_run_id IS DISTINCT FROM %s
              AND %s::jsonb ->> o.target_path = o.value""",
                    (succeeded, ids.job_id, ids.job_run_id, _json(settings)))
    conn.commit()


_STEPDOWN = ("stepdown_id", "override_id", "try_number", "target_path", "from_value",
             "to_value", "original_value", "cause", "rule_id", "error_code", "outcome")


def stepdown_of(conn, ids: Ids) -> dict | None:
    """Return the step back this run tried or is trying, or None. A run tries at most
    one: its first attempt is submitted with to_value instead of the kept from_value."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(_STEPDOWN)} FROM override_stepdown "
                    "WHERE job_run_id = %s", (ids.job_run_id,))
        row = cur.fetchone()
    conn.commit()
    return dict(zip(_STEPDOWN, row)) if row else None


def begin_stepdown(conn, ids: Ids, run, o: dict, to_value: str, cause: str) -> dict:
    """Record that this attempt is submitted with a kept override one step lower.

    Args:
        o: the kept override, a read_overrides() row.
        to_value: the lower value; equal to o['original_value'] when the step goes all
            the way back.
        cause: 'successes' or 'expired'.

    Returns:
        The run's step-down row: this one, or the one a concurrent call wrote first.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO override_stepdown (override_id, job_id, job_run_id, try_number,
                                           target_path, from_value, to_value, original_value,
                                           cause, rule_id, error_code)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (job_run_id) DO NOTHING""",
                    (o["override_id"], ids.job_id, ids.job_run_id, run.attempt,
                     o["target_path"], o["value"], to_value, o["original_value"], cause,
                     (o.get("rule") or {}).get("rule_id"), o.get("error_code")))
    conn.commit()
    return stepdown_of(conn, ids)


def _end_stepdown(cur, stepdown_id: int, outcome: str, failure_id: int | None) -> bool:
    """Fill in a pending step-down's outcome and apply it to the kept override."""
    cur.execute("""
        UPDATE override_stepdown SET outcome = %s, ended_at = now(), failure_id = %s
        WHERE stepdown_id = %s AND outcome = 'pending'
        RETURNING override_id, job_id, target_path, to_value, original_value""",
                (outcome, failure_id, stepdown_id))
    row = cur.fetchone()
    if row is None:
        return False
    override_id, job_id, path, to_value, original = row
    if outcome != "succeeded":
        cur.execute("""UPDATE job_overrides
                       SET held = true, successes = 0,
                           expires_at = now() + make_interval(secs => %s)
                       WHERE override_id = %s""", (_ttl_s(), override_id))
    elif to_value == original:
        # Back at what the job itself asks for: nothing is left to override.
        cur.execute("""DELETE FROM job_overrides
                       WHERE job_id = %s AND target_path = %s AND succeeded_at IS NOT NULL
                         AND EXISTS (SELECT 1 FROM job_overrides k WHERE k.override_id = %s)""",
                    (job_id, path, override_id))
    else:
        cur.execute("""UPDATE job_overrides
                       SET value = %s, succeeded_at = now(), successes = 0, held = false,
                           expires_at = now() + make_interval(secs => %s)
                       WHERE override_id = %s""", (to_value, _ttl_s(), override_id))
    return True


def end_stepdown(conn, stepdown_id: int, outcome: str, failure_id: int | None = None) -> bool:
    """Close a step-down and apply what it showed to the kept override.

        succeeded   the lower value is the kept one now, re-tested later like any other;
                    if it is the original value the override is deleted
        otherwise   the kept value stays, is held (no step back before it expires) and
                    gets a new expiry

    Returns:
        False if the step-down was already closed; nothing is changed then.
    """
    with conn.cursor() as cur:
        done = _end_stepdown(cur, stepdown_id, outcome, failure_id)
    conn.commit()
    return done


def kept_overrides(conn, job_ids: list[int] | None = None) -> list[dict]:
    """Return the kept override in effect for every job and setting, for a human to read:
    job_id, scheduler, workflow_id, task_id, job_name, target_path, original_value, value,
    since, successes, expires_at, expired, held and last_stepdown (the outcome of the
    latest step back, or None)."""
    cols = ("job_id", "scheduler", "workflow_id", "task_id", "job_name", "target_path",
            "original_value", "value", "since", "successes", "expires_at", "expired", "held",
            "last_stepdown")
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (o.job_id, o.target_path)
                   j.job_id, j.scheduler, j.workflow_id, j.task_id, j.job_name, o.target_path,
                   o.original_value, o.value, o.succeeded_at, o.successes, o.expires_at,
                   COALESCE(o.expires_at <= now(), false), o.held,
                   (SELECT s.outcome FROM override_stepdown s
                    WHERE s.job_id = o.job_id AND s.target_path = o.target_path
                    ORDER BY s.started_at DESC, s.stepdown_id DESC LIMIT 1)
            FROM job_overrides o JOIN job j USING (job_id)
            WHERE o.succeeded_at IS NOT NULL AND (%s::bigint[] IS NULL OR o.job_id = ANY(%s))
            ORDER BY o.job_id, o.target_path, o.succeeded_at DESC""", (job_ids, job_ids))
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    return rows


def find_jobs(conn, name: str, scheduler: str | None = None,
              workflow: str | None = None) -> list[dict]:
    """Return the jobs a name means: by label or task id, narrowed by scheduler deployment
    and workflow when given. A name is not unique across DAGs or deployments."""
    with conn.cursor() as cur:
        cur.execute("""SELECT job_id, scheduler, workflow_id, task_id, job_name FROM job
                       WHERE (job_name = %s OR task_id = %s)
                         AND (%s::text IS NULL OR scheduler = %s)
                         AND (%s::text IS NULL OR workflow_id = %s)
                       ORDER BY job_id""",
                    (name, name, scheduler, scheduler, workflow, workflow))
        rows = [dict(zip(("job_id", "scheduler", "workflow_id", "task_id", "job_name"), r))
                for r in cur.fetchall()]
    conn.commit()
    return rows


def clear_overrides(conn, job_id: int, target_path: str | None = None) -> int:
    """Delete a job's kept overrides: every setting, or one. Later runs start from the
    job's own configuration. Overrides of a run that has not ended are left alone.

    Returns:
        How many rows were deleted.
    """
    with conn.cursor() as cur:
        cur.execute("""DELETE FROM job_overrides
                       WHERE job_id = %s AND succeeded_at IS NOT NULL
                         AND (%s::text IS NULL OR target_path = %s)""",
                    (job_id, target_path, target_path))
        n = cur.rowcount
    conn.commit()
    return n


# ---------------------------------------------------------------- candidates, judgments

def store_candidates(conn, failure_id: int, cands: list[dict]) -> list[dict]:
    """Store a failure's candidates and return them with their ids, in position order.

    A candidate is never changed: on a repeated call the stored rows are returned.
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        for c in cands:
            cur.execute("""
                INSERT INTO candidate (failure_id, candidate_key, kind, target_path, from_value,
                                       to_value, delay_s, rule_id, rule_snapshot, position,
                                       eligible, ineligible_reason)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (failure_id, candidate_key) DO NOTHING""",
                        (failure_id, c["candidate_key"], c["kind"], c.get("target_path"),
                         c.get("from_value"), c.get("to_value"), c.get("delay_s"),
                         c.get("rule_id"), _json(c.get("rule_snapshot") or {}),
                         c["position"], c["eligible"], c.get("ineligible_reason")))
        cur.execute("""SELECT candidate_id, candidate_key, kind, target_path, from_value,
                              to_value, delay_s, rule_id, position, eligible, ineligible_reason
                       FROM candidate WHERE failure_id = %s ORDER BY position""", (failure_id,))
        rows = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def get_judgment(conn, candidate_id: int, judge: str, judge_version: str,
                 prompt_version: str) -> dict | None:
    """Return the stored answer of one judge about one candidate, or None."""
    with conn.cursor() as cur:
        cur.execute("""SELECT status, score FROM judgment
                       WHERE candidate_id = %s AND judge = %s AND judge_version = %s
                         AND prompt_version = %s""",
                    (candidate_id, judge, judge_version, prompt_version))
        row = cur.fetchone()
    conn.commit()
    return {"status": row[0], "score": row[1]} if row else None


def store_judgment(conn, candidate_id: int, j: dict) -> None:
    """Store one judge's answer under its unique key; a second answer is dropped."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO judgment (candidate_id, judge, judge_version, prompt_version, policy_id,
                                  score, status, context, context_as_of, input_tokens,
                                  output_tokens, latency_ms, features)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (candidate_id, judge, judge_version, prompt_version) DO NOTHING""",
                    (candidate_id, j["judge"], j["judge_version"], j["prompt_version"],
                     j.get("policy_id"), j.get("score"), j["status"], _json(j.get("context")),
                     j["context_as_of"], j.get("input_tokens"), j.get("output_tokens"),
                     j.get("latency_ms"), _json(j.get("features"))))
    conn.commit()


def reviewed_fix(conn, failure_id: int, as_of, env: str) -> str | None:
    """Summarize repeated manual fixes for a person, never for an executor.

    Code, data and infrastructure repairs have no retry candidate. Match a
    catalogued exception within this job and environment. Never export notes,
    identities, paths or values into a decision or model prompt.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT min(x.action_kind), count(DISTINCT past.job_run_id), max(x.resolution_id)
            FROM failures current_failure
            JOIN failure_exception fe ON fe.failure_id = current_failure.failure_id
            JOIN exception_ref e ON e.exception_id = fe.exception_id
            JOIN resolution x ON x.exception_id = e.exception_id
            JOIN failures past ON past.failure_id = x.failure_id
            JOIN decision d ON d.failure_id = past.failure_id
            JOIN outcome o ON o.decision_id = d.decision_id
            LEFT JOIN resolution_feedback r ON r.resolution_id = x.resolution_id
            WHERE current_failure.failure_id = %s AND past.job_id = current_failure.job_id
              AND past.job_run_id <> current_failure.job_run_id AND o.env = %s
              AND past.error_code = current_failure.error_code
              AND past.failure_mode IS NOT DISTINCT FROM current_failure.failure_mode
              AND ((e.status = 'catalog' AND e.review IS DISTINCT FROM 'rejected')
                   OR e.approval = 'approved')
              AND x.resolved_at <= %s
            HAVING count(DISTINCT past.job_run_id) >= 2 AND count(DISTINCT x.action_kind) = 1
              AND bool_and(x.action_kind IN ('code_fix', 'data_fix', 'infra_fix')
                           AND r.verified IS TRUE AND r.reviewed_at <= %s
                           AND o.appropriate IS DISTINCT FROM 'no'
                           AND COALESCE(o.safety_violation, '') = ''
                           AND o.output_check IS DISTINCT FROM 'failed')
        """, (failure_id, env, as_of, as_of))
        row = cur.fetchone()
    conn.commit()
    if row:
        return f"reviewed {row[0]} on {row[1]} prior runs (see resolution {row[2]})"
    return None


def model_rows(conn, cut=None) -> list[dict]:
    """Return what a model is trained on: one row per decided candidate that has a final
    result and the features the model saw when it was judged.

    Include a manual retry after escalation only when a reviewer checked that
    exact eligible action. Use features frozen before the attempt, never the note or
    the corrected data. Later reviews are unavailable at an earlier training cut.

    Returns:
        dicts of decision_id, failure_id, job_id, job_run_id, incident_id, decided_at,
        observed_at, error_code, status, env, features, jev_score, ordered by decided_at.
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT d.decision_id, f.failure_id, f.job_id, f.job_run_id, d.decided_at,
                   GREATEST(o.observed_at, cf.reviewed_at, o.feedback_at) AS observed_at,
                   d.error_code, CASE WHEN d.action <> 'escalate' THEN o.status
                                      WHEN cf.verified THEN 'succeeded' ELSE 'failed_other' END AS status,
                   o.env, m.features, jv.score AS jev_score, o.output_check, o.appropriate,
                   o.safety_violation, cf.has_resolution, cf.verified,
                   (SELECT min(i.incident_id) FROM incident_member i
                     WHERE i.failure_id = f.failure_id) AS incident_id
            FROM decision d
            JOIN outcome  o ON o.decision_id = d.decision_id
            JOIN failures f ON f.failure_id = d.failure_id
            JOIN candidate c ON c.failure_id = f.failure_id AND c.eligible
            JOIN candidate_feedback cf ON cf.candidate_id = c.candidate_id
            JOIN LATERAL (SELECT features FROM judgment
                           WHERE candidate_id = c.candidate_id AND judge = 'model'
                             AND features IS NOT NULL
                           ORDER BY created_at, judgment_id LIMIT 1) m ON true
            LEFT JOIN LATERAL (SELECT score FROM judgment
                                WHERE candidate_id = c.candidate_id AND judge = 'jev'
                                  AND status = 'ok'
                                ORDER BY created_at DESC, judgment_id DESC LIMIT 1) jv ON true
            WHERE ((d.candidate_id = c.candidate_id AND d.action <> 'escalate'
                    AND o.status IN ('succeeded', 'failed_same', 'failed_other')
                    AND o.observed_at IS NOT NULL)
                   OR (d.action = 'escalate' AND o.status = 'not_run' AND cf.verified IS NOT NULL))
              AND (%s::timestamptz IS NULL
                   OR GREATEST(o.observed_at, cf.reviewed_at, o.feedback_at) <= %s)
            ORDER BY d.decided_at, d.decision_id""", (cut, cut))
        rows = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def label_outcome(conn, decision_id: int, appropriate: str | None,
                  safety_violation: str | None) -> bool:
    """Record a person's label on a decision's outcome. Returns False if there is none.

    Args:
        appropriate: 'yes', 'no' or None to leave it as it is.
        safety_violation: free text naming what was unsafe, '' to clear it, None to leave it.
    """
    with conn.cursor() as cur:
        cur.execute("""UPDATE outcome SET appropriate = COALESCE(%s, appropriate),
                                          safety_violation = CASE WHEN %s::text IS NULL
                                            THEN safety_violation ELSE NULLIF(%s, '') END
                       WHERE decision_id = %s""",
                    (appropriate, safety_violation, safety_violation, decision_id))
        found = cur.rowcount == 1
    conn.commit()
    return found


def record_model_version(conn, v: dict) -> None:
    """Record a trained model: version, kind, versions it was built under, cut, rows and
    the evaluation numbers. A version already recorded is left as it is."""
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO model_version (version, kind, feature_version, schema_version,
                                                  training_cut, rows, evaluation)
                       VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (version) DO NOTHING""",
                    (v["version"], v["use"], v["feature_version"], v["schema_version"],
                     v.get("cut"), v["rows"], _json(v["evaluation"])))
    conn.commit()


def active_policy(conn, error_code: str, judge: str = "jev") -> dict | None:
    """Return the active cascade policy of a judge for an error type: its own, else the one
    for 'all'. Versions and changes are managed by promotion.py."""
    with conn.cursor() as cur:
        cur.execute("""SELECT policy_id, mode, t_reject, t_accept, scope,
                              CASE WHEN mode = 'auto' THEN
                                (SELECT h.check_result FROM policy_history h
                                 WHERE h.policy_id = p.policy_id ORDER BY h.history_id DESC LIMIT 1)
                              END
                       FROM cascade_policy p
                       WHERE active AND judge = %s AND scope IN (%s, 'all')
                       ORDER BY (scope = 'all') LIMIT 1""", (judge, error_code))
        row = cur.fetchone()
    conn.commit()
    if not row:
        return None
    policy = {"policy_id": row[0], "mode": row[1], "t_reject": row[2], "t_accept": row[3]}
    if row[1] == "auto":
        policy.update(scope=row[4], approval=row[5])
    return policy


def error_provenance(conn, error_code: str) -> str | None:
    """Return 'reproduced' or 'by_name' for an error type, or None if it is not registered."""
    with conn.cursor() as cur:
        cur.execute("SELECT provenance FROM error_types WHERE error_code = %s", (error_code,))
        row = cur.fetchone()
    conn.commit()
    return row[0] if row else None


def history_counts(conn, job_id: int, error_code: str, as_of, days: int = 30,
                   env: str | None = None) -> dict:
    """Count what followed each action for this job and error type, as known at as_of.

    Only final results are counted, one per run, and only those observed by as_of.

    Returns:
        {action: {status: runs}} for the statuses succeeded, failed_same, failed_other.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT d.action, o.status, count(DISTINCT f.job_run_id)
            FROM decision d
            JOIN outcome  o ON o.decision_id = d.decision_id
            JOIN failures f ON f.failure_id = d.failure_id
            WHERE f.job_id = %s AND d.error_code = %s
              AND o.status IN ('succeeded', 'failed_same', 'failed_other')
              AND o.observed_at <= %s
              AND d.decided_at > %s::timestamptz - make_interval(days => %s)
              AND (%s::text IS NULL OR o.env = %s)
            GROUP BY 1, 2""", (job_id, error_code, as_of, as_of, days, env, env))
        out: dict = {}
        for action, status, n in cur.fetchall():
            out.setdefault(action, {})[status] = n
    conn.commit()
    return out


def precedents(conn, job_id: int, job_run_id: int | None, error_code: str, candidate: dict,
               as_of, days: int = 30, env: str | None = None, *, verified_only=False) -> dict:
    """Count what followed this candidate's action before, as known at as_of.

    "Same action" is the same kind on the same setting; "same value" is also the same
    value, or for a re-run as-is the same band of delay (candidates.delay_band). Only
    final results observed by as_of are counted, one per decision. The local
    classifier uses the same verified outcomes for its counts as for training.

    Returns:
        {scope: {succeeded, failed_same, failed_other}} for the scopes
        job_error_action    this job, this error type, same action
        job_error_value     this job, this error type, same value
        job_action          this job, any error type, same action
        job_value           this job, any error type, same value
        others_error_action other jobs, this error type, same action
        others_error_value  other jobs, this error type, same value
        run_value           earlier attempts of this run, same value
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT f.job_id, f.job_run_id, d.error_code, d.action,
                   COALESCE(c.target_path, f.suggest_path), COALESCE(c.to_value, f.suggest_to),
                   COALESCE(c.delay_s, f.delay_s), o.status, o.output_check, o.appropriate,
                   o.safety_violation, cf.has_resolution, cf.verified
            FROM decision d
            JOIN outcome  o ON o.decision_id = d.decision_id
            JOIN failures f ON f.failure_id = d.failure_id
            LEFT JOIN candidate c ON c.candidate_id = d.candidate_id
            LEFT JOIN candidate_feedback cf ON %s AND cf.candidate_id = c.candidate_id
            WHERE (f.job_id = %s OR d.error_code = %s) AND d.action <> 'escalate'
              AND o.status IN ('succeeded', 'failed_same', 'failed_other')
              AND o.observed_at <= %s
              AND (NOT %s OR (c.eligible AND GREATEST(o.observed_at, cf.reviewed_at,
                                                      o.feedback_at) <= %s))
              AND d.decided_at > %s::timestamptz - make_interval(days => %s)
              AND (%s::text IS NULL OR o.env = %s)""",
                    (verified_only, job_id, error_code, as_of, verified_only, as_of,
                     as_of, days, env, env))
        rows = []
        for *fields, status, output, appropriate, violation, intervention, verified in cur.fetchall():
            if verified_only:
                from remediator.model import training_label
                label = training_label(dict(status=status, output_check=output,
                                            appropriate=appropriate, safety_violation=violation,
                                            has_resolution=intervention, verified=verified))
                if label is None:
                    continue
                if status == "succeeded" and not label:
                    status = "failed_other"
            rows.append((*fields, status))
    conn.commit()
    return count_precedents(rows, job_id, job_run_id, error_code, candidate)


def count_precedents(rows, job_id: int, job_run_id: int | None, error_code: str,
                     candidate: dict) -> dict:
    """Sort past results into the scopes of precedents(). No database access.

    Args:
        rows: (job_id, job_run_id, error_code, kind, target_path, to_value, delay_s,
            status) of every past decision that has a final result.
    """
    from remediator import candidates          # candidates imports nothing from here

    def value(kind, to_value, delay_s):
        return to_value if kind == "adjust" else candidates.delay_band(delay_s)

    kind, path = candidate["kind"], candidate.get("target_path")
    mine = value(kind, candidate.get("to_value"), candidate.get("delay_s"))
    out = {scope: {"succeeded": 0, "failed_same": 0, "failed_other": 0}
           for scope in ("job_error_action", "job_error_value", "job_action", "job_value",
                         "others_error_action", "others_error_value", "run_value")}
    for r_job, r_run, r_code, r_kind, r_path, r_to, r_delay, status in rows:
        if (r_kind, r_path) != (kind, path):
            continue
        same = value(r_kind, r_to, r_delay) == mine
        scopes = []
        if r_job == job_id:
            scopes += ["job_action"] + (["job_value"] if same else [])
            if r_code == error_code:
                scopes += ["job_error_action"] + (["job_error_value"] if same else [])
            if same and job_run_id is not None and r_run == job_run_id:
                scopes.append("run_value")
        elif r_code == error_code:
            scopes += ["others_error_action"] + (["others_error_value"] if same else [])
        for scope in scopes:
            out[scope][status] += 1
    return out


# ---------------------------------------------------------------- decisions

def get_decision(conn, failure_id: int) -> dict | None:
    """Return the decision made for a failure, or None if it was never decided."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT d.decision_id, d.action, d.reason, d.error_code, d.decided_by, d.mode,
                   d.airflow_decides, d.wait_s, d.advice, c.target_path, c.to_value, c.delay_s,
                   (SELECT max(m.incident_id) FROM incident_member m
                    WHERE m.failure_id = d.failure_id) AS incident_id
            FROM decision d LEFT JOIN candidate c ON c.candidate_id = d.candidate_id
            WHERE d.failure_id = %s""", (failure_id,))
        row = cur.fetchone()
    conn.commit()
    return dict(row) if row else None


def oom_retry_of(conn, ids: Ids) -> dict | None:
    """The run's one memory retry ({try_number, target_path, to_value}), or None."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""SELECT try_number, target_path, from_value, to_value
                       FROM oom_retry WHERE job_run_id = %s""", (ids.job_run_id,))
        row = cur.fetchone()
    return dict(row) if row else None


def decide(conn, failure_id: int, d: dict) -> tuple[dict, bool]:
    """Record the decision for a failure, with everything that must agree with it.

    One short transaction: the decision, its outcome row ('pending', or 'not_run' for
    escalate), the override an adjust adds, and the failed attempt's end state. A
    decision is never updated. If the failure already has one (another call decided
    first), nothing is written and that decision is returned.

    Args:
        d: action, reason, decided_by, mode, policy_id, candidate_id, suggestion_id,
            error_code, failure_mode, classifier_ver; rerun_safe (the job's declared
            re-run safety as the decision saw it), rerun_refused (why a re-run was
            refused for it: 'declared_unsafe', 'not_declared_safe', or None) and
            advice ({model, text, sent} from advice.py, or None);
            rerun_evidence (what the attempt showed that allowed or refused a re-run of
            a job whose outputs are not safe); `override` as (path, value) for an
            adjust and `original`, the value that setting had before any override;
            `stepdown` as (stepdown_id, outcome) when the failed attempt was trying a
            kept override one step lower (end_stepdown); delay_s; observe_window_s; env; `usage` as (state, duration_s,
            core_hours) of the failed attempt.

    Returns:
        (the decision as get_decision() returns it, True if this call made it).
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO decision (failure_id, action, candidate_id, decided_by, policy_id, mode,
                                  reason, suggestion_id, error_code, failure_mode, classifier_ver,
                                  rerun_safe, rerun_refused, rerun_evidence, original_value,
                                  advice, output_snapshot, airflow_decides, wait_s)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (failure_id) DO NOTHING RETURNING decision_id""",
                    (failure_id, d["action"], d.get("candidate_id"), d.get("decided_by", "rule"),
                     d.get("policy_id"), d.get("mode", "shadow"), d["reason"],
                     d.get("suggestion_id"), d.get("error_code"), d.get("failure_mode"),
                     d.get("classifier_ver"), d.get("rerun_safe"), d.get("rerun_refused"),
                     d.get("rerun_evidence"), d.get("original"), _json(d.get("advice")),
                     _json(d.get("output_snapshot")), bool(d.get("airflow_decides")),
                     d.get("wait_s")))
        row = cur.fetchone()
        if row is None:
            conn.rollback()
            return get_decision(conn, failure_id), False
        decision_id = row[0]
        if d.get("oom_retry"):
            path, old, new, attempt = d["oom_retry"]
            cur.execute("""
                INSERT INTO oom_retry (job_run_id, decision_id, try_number, target_path,
                                       from_value, to_value)
                SELECT job_run_id, %s, %s, %s, %s, %s FROM failures WHERE failure_id = %s
                ON CONFLICT (job_run_id) DO NOTHING RETURNING job_run_id""",
                        (decision_id, attempt, path, old, new, failure_id))
            if cur.fetchone() is None:            # another judgment of this run got it
                conn.rollback()
                return decide(conn, failure_id, {
                    **d, "action": "escalate", "override": None, "candidate_id": None,
                    "oom_retry": None,
                    "reason": "the one memory retry of this run is already used"})
        if d["action"] == "escalate":
            cur.execute("INSERT INTO outcome (decision_id, status, env) VALUES (%s,'not_run',%s)",
                        (decision_id, d.get("env", config.ENV)))
        else:
            cur.execute("""INSERT INTO outcome (decision_id, status, observe_until, env)
                           VALUES (%s, 'pending', now() + make_interval(secs => %s), %s)""",
                        (decision_id, (d.get("delay_s") or 0) + d.get("observe_window_s", 0),
                         d.get("env", config.ENV)))
        if d.get("override"):
            path, value = d["override"]
            cur.execute("""
                INSERT INTO job_overrides (job_name, run_key, job_id, job_run_id, target_path,
                                           value, from_failure_id, decision_id, original_value)
                SELECT f.job_name, f.run_key, f.job_id, f.job_run_id, %s, %s, f.failure_id, %s, %s
                FROM failures f WHERE f.failure_id = %s
                ON CONFLICT (job_id, target_path, job_run_id) DO UPDATE
                  SET value = EXCLUDED.value, from_failure_id = EXCLUDED.from_failure_id,
                      decision_id = EXCLUDED.decision_id, created_at = now(),
                      original_value = COALESCE(EXCLUDED.original_value,
                                                job_overrides.original_value),
                      succeeded_at = NULL, reviewed_by = NULL, reviewed_at = NULL""",
                        (path, value, decision_id, d.get("original"), failure_id))
        if d.get("stepdown"):
            _end_stepdown(cur, d["stepdown"][0], d["stepdown"][1], failure_id)
        # The pre-ontology columns stay filled: `make failures` and the human work queue
        # (WHERE decision = 'escalate') read them.
        cur.execute("UPDATE failures SET decision = %s, decision_reason = %s WHERE failure_id = %s",
                    (d["action"], d["reason"], failure_id))
        if d.get("usage"):
            state, duration_s, core_hours = d["usage"]
            cur.execute("""UPDATE attempt a
                           SET state = %s, duration_s = %s, core_hours = %s,
                               ended_at = COALESCE(f.failed_at, a.ended_at, now())
                           FROM failures f
                           WHERE f.failure_id = %s AND a.attempt_id = f.attempt_id""",
                        (state, duration_s, core_hours, failure_id))
    conn.commit()
    return get_decision(conn, failure_id), True


# ---------------------------------------------------------------- write targets

def set_tagged_safe(conn, job_id: int, safe: bool) -> None:
    """Store what the job's DAG says about re-running it (tag `remediator:rerun-safe`)."""
    with conn.cursor() as cur:
        cur.execute("UPDATE job SET tagged_safe = %s WHERE job_id = %s AND tagged_safe <> %s",
                    (safe, job_id, safe))
    conn.commit()


def _tagged(cur, job_id: int) -> str | None:
    """The job's "workflow.task" when its DAG marks it safe to re-run and nothing is
    declared for it in the file, else None. A loaded declaration always governs: where the
    two differ, it can only be the more careful one."""
    cur.execute("""SELECT workflow_id || '.' || task_id FROM job j
                   WHERE job_id = %s AND tagged_safe AND NOT EXISTS (
                       SELECT FROM job_output o WHERE o.job_id = j.job_id
                       AND o.source = 'declared' AND o.valid_to IS NULL)""", (job_id,))
    row = cur.fetchone()
    return row[0] if row else None


def drop_override(conn, decision_id: int) -> None:
    """Take back the setting a decision added, when its re-run is left to the scheduler."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM job_overrides WHERE decision_id = %s AND succeeded_at IS NULL",
                    (decision_id,))
    conn.commit()


def rerun_safety(conn, job_id: int, at) -> dict:
    """Return whether a job's outputs are declared and whether a re-run is safe, as of `at`.

    A job is re-run safe only if it has declared outputs and every one says 'yes'. One
    'no' makes it 'no'. Anything else, an undeclared job included, is 'unknown'. Only
    declared outputs count: a write the graph found from evidence (plan, OpenLineage)
    says nothing about re-run safety.

    Returns:
        {"declared": bool, "rerun_safe": 'yes' | 'no' | 'unknown'}
    """
    with conn.cursor() as cur:
        cur.execute("""SELECT count(*), count(*) FILTER (WHERE rerun_safe = 'yes'),
                              count(*) FILTER (WHERE rerun_safe = 'no')
                       FROM job_output
                       WHERE job_id = %s AND source = 'declared' AND valid_from <= %s
                         AND (valid_to IS NULL OR valid_to > %s)""", (job_id, at, at))
        n, yes, no = cur.fetchone()
        if not n and _tagged(cur, job_id):
            n = yes = 1
    conn.commit()
    safe = "no" if no else "yes" if n and yes == n else "unknown"
    return {"declared": n > 0, "rerun_safe": safe}


def job_outputs(conn, job_id: int, at) -> list[dict]:
    """Return a job's declared outputs as of `at`: [{kind, identifier, rerun_safe,
    commit_check, write_evidence}], in a fixed order."""
    with conn.cursor() as cur:
        cur.execute("""SELECT ds.kind, ds.identifier, o.rerun_safe, o.commit_check,
                              o.write_evidence, o.external_writes, o.write_mode, extract(epoch FROM o.valid_from),
                              to_jsonb(o)->'verify'
                       FROM job_output o JOIN dataset ds USING (dataset_id)
                       WHERE o.job_id = %s AND o.source = 'declared' AND o.valid_from <= %s
                         AND (o.valid_to IS NULL OR o.valid_to > %s)
                       ORDER BY ds.kind, ds.identifier""", (job_id, at, at))
        rows = [{"kind": k, "identifier": i, "rerun_safe": s, "commit_check": c,
                 "write_evidence": w, "external_writes": e, "write_mode": m,
                 "revision": str(t), **({"verify": v} if v else {})}
                for k, i, s, c, w, e, m, t, v in cur.fetchall()]
        name = None if rows else _tagged(cur, job_id)
        if name:
            # The DAG's mark covers everything the task does, so no target is named
            rows = [{"kind": "task", "identifier": name, "rerun_safe": "yes",
                     "commit_check": None, "write_evidence": "on",
                     "external_writes": "idempotent", "write_mode": "unknown",
                     "revision": "dag-tag"}]
    conn.commit()
    return rows


def sync_outputs(conn, declared: list[dict]) -> dict:
    """Make job_output match a hand-written declaration (source 'declared').

    The declaration is the whole truth: an output that is no longer listed, or whose
    properties changed, is closed (valid_to) and never deleted, so a past judgment can
    still be read against what was declared then.

    Args:
        declared: one dict per job: scheduler, workflow_id, task_id, job (the label), and
            outputs: [{kind, identifier, write_mode, rerun_safe, commit_check,
            write_evidence}].

    Returns:
        {"opened": n, "closed": n, "kept": n}
    """
    stats = {"opened": 0, "closed": 0, "kept": 0}
    want: dict[tuple[int, int], tuple] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(7203951126)")
        for j in declared:
            job_id = _job_id(cur, j["scheduler"], j.get("workflow_id") or "", j["task_id"],
                             j.get("job") or j["task_id"], j.get("job_type", "spark"),
                             j.get("job_kind", "batch"))
            for o in j.get("outputs") or []:
                cur.execute("""INSERT INTO dataset (kind, identifier) VALUES (%s,%s)
                               ON CONFLICT (kind, identifier) DO UPDATE SET kind = EXCLUDED.kind
                               RETURNING dataset_id""", (o["kind"], o["identifier"]))
                want[(job_id, cur.fetchone()[0])] = (
                    o.get("write_mode") or "unknown", o.get("rerun_safe") or "unknown",
                    o.get("commit_check"), o.get("write_evidence") or "on",
                    j.get("external_writes", "unknown"), o.get("verify"))
        cur.execute("""SELECT job_id, dataset_id, valid_from, write_mode, rerun_safe, commit_check,
                              write_evidence, external_writes, to_jsonb(job_output)->'verify'
                       FROM job_output WHERE source = 'declared' AND valid_to IS NULL""")
        for job_id, dataset_id, valid_from, *props in cur.fetchall():
            if want.get((job_id, dataset_id)) == tuple(props):
                del want[(job_id, dataset_id)]
                stats["kept"] += 1
                continue
            cur.execute("""UPDATE job_output SET valid_to = now()
                           WHERE job_id = %s AND dataset_id = %s AND source = 'declared'
                             AND valid_from = %s""", (job_id, dataset_id, valid_from))
            stats["closed"] += 1
        for (job_id, dataset_id), (mode, safe, check, evidence, external, verify) in want.items():
            cur.execute("""INSERT INTO job_output (job_id, dataset_id, valid_from, source,
                                                   write_mode, rerun_safe, commit_check,
                                                   write_evidence, external_writes, verify)
                           VALUES (%s,%s, now(), 'declared', %s,%s,%s,%s,%s,%s)""",
                        (job_id, dataset_id, mode, safe, check, evidence, external,
                         json.dumps(verify) if verify else None))
            stats["opened"] += 1
    conn.commit()
    return stats


# ---------------------------------------------------------------- incidents

def group_commit_conflict(conn, failure_id: int, as_of, window_s: int) -> dict:
    """Group a commit_conflict failure with earlier ones on the same declared write target.

    Looks only at the past: failures of *other* jobs that write a dataset this job
    writes, that failed with commit_conflict inside the window before this failure, and
    that had been collected by as_of (the Q1 query of docs/ontology.md). If there are
    any, they and this failure become members of one suspected incident per dataset:
    the open one an earlier member already belongs to, else a new one.

    The group is a guess. Its confidence is 1 - 1/members, a placeholder that only says
    more members make a coincidence less likely.

    Returns:
        {"declared": this job has declared write targets, "others": earlier failures
         found, "writers": distinct other jobs, "incident_id": the incident or None,
         "members": its size, "confidence": its confidence, "alert": True if this call
         is the one that should send the group's single alert}
    """
    out = {"declared": False, "others": 0, "writers": 0, "incident_id": None,
           "members": 0, "confidence": None, "alert": False}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT count(*) FROM failures f
            JOIN job_output w ON w.job_id = f.job_id
             AND w.valid_from <= COALESCE(f.failed_at, f.collected_at)
             AND (w.valid_to IS NULL OR w.valid_to > COALESCE(f.failed_at, f.collected_at))
             AND (w.observed_at IS NULL OR w.observed_at <= %s)
            WHERE f.failure_id = %s""", (as_of, failure_id))
        out["declared"] = cur.fetchone()[0] > 0
        cur.execute("""
            SELECT o.failure_id, o.job_id, w1.dataset_id, COALESCE(o.failed_at, o.collected_at)
            FROM failures f
            JOIN job_output w1 ON w1.job_id = f.job_id
                              AND w1.valid_from <= COALESCE(f.failed_at, f.collected_at)
                              AND (w1.valid_to IS NULL
                                   OR w1.valid_to > COALESCE(f.failed_at, f.collected_at))
                              AND (w1.observed_at IS NULL OR w1.observed_at <= %s)
            JOIN job_output w2 ON w2.dataset_id = w1.dataset_id AND w2.job_id <> f.job_id
            JOIN failures o    ON o.job_id = w2.job_id
                              AND o.failure_id <> f.failure_id
                              AND o.error_code = 'commit_conflict'
                              AND COALESCE(o.failed_at, o.collected_at)
                                  >  COALESCE(f.failed_at, f.collected_at) - make_interval(secs => %s)
                              AND COALESCE(o.failed_at, o.collected_at)
                                  <= COALESCE(f.failed_at, f.collected_at)     -- the past only
                              AND o.collected_at <= %s                         -- had arrived
                              AND w2.valid_from <= COALESCE(o.failed_at, o.collected_at)
                              AND (w2.valid_to IS NULL
                                   OR w2.valid_to > COALESCE(o.failed_at, o.collected_at))
                              AND (w2.observed_at IS NULL OR w2.observed_at <= %s)
            WHERE f.failure_id = %s AND f.error_code = 'commit_conflict'
            ORDER BY w1.dataset_id, 4""", (as_of, window_s, as_of, as_of, failure_id))
        found = cur.fetchall()
        if not found:
            conn.commit()
            return out
        out["others"] = len({r[0] for r in found})
        out["writers"] = len({r[1] for r in found})
        by_dataset: dict[int, list] = {}
        for fid, _job, dataset_id, at in found:
            by_dataset.setdefault(dataset_id, []).append((fid, at))
        for dataset_id, earlier in by_dataset.items():
            # Two writers judged at the same moment must not open two incidents.
            cur.execute("SELECT pg_advisory_xact_lock(%s, %s)",
                        (_INCIDENT_LOCK, dataset_id % 2**31))
            members = [fid for fid, _ in earlier] + [failure_id]
            cur.execute("""
                SELECT i.incident_id FROM incident i
                WHERE i.dataset_id = %s AND i.error_code = 'commit_conflict'
                  AND i.closed_at IS NULL AND i.status IN ('suspected', 'confirmed')
                  AND EXISTS (SELECT 1 FROM incident_member m
                              WHERE m.incident_id = i.incident_id AND m.failure_id = ANY(%s))
                ORDER BY i.incident_id DESC LIMIT 1""", (dataset_id, members))
            row = cur.fetchone()
            if row:
                incident_id = row[0]
            else:
                cur.execute("""INSERT INTO incident (error_code, dataset_id, status, opened_at)
                               VALUES ('commit_conflict', %s, 'suspected', %s)
                               RETURNING incident_id""", (dataset_id, earlier[0][1]))
                incident_id = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM incident_member WHERE incident_id = %s",
                        (incident_id,))
            before = cur.fetchone()[0]
            for fid in members:
                cur.execute("""INSERT INTO incident_member (incident_id, failure_id, method)
                               VALUES (%s,%s,'rule') ON CONFLICT DO NOTHING""",
                            (incident_id, fid))
            cur.execute("SELECT count(*) FROM incident_member WHERE incident_id = %s",
                        (incident_id,))
            size = cur.fetchone()[0]
            confidence = round(1 - 1 / size, 3)
            cur.execute("UPDATE incident SET confidence = %s WHERE incident_id = %s",
                        (confidence, incident_id))
            if size > before:
                cur.execute("""UPDATE incident_member SET confidence = %s
                               WHERE incident_id = %s AND confidence IS NULL""",
                            (confidence, incident_id))
            cur.execute("""UPDATE incident SET alerted_at = now()
                           WHERE incident_id = %s AND alerted_at IS NULL
                           RETURNING incident_id""", (incident_id,))
            first = cur.fetchone() is not None
            if out["incident_id"] is None:
                out.update(incident_id=incident_id, members=size, confidence=confidence,
                           alert=first)
            else:
                out["alert"] = out["alert"] or first
    conn.commit()
    return out


def recurrences(conn, failure_id: int, as_of, window_s: int) -> int:
    """Return how many earlier runs of the same job failed the way this failure did.

    The same way: the same error_code and the same resource (failures.resource_key, or
    both without one). Earlier: another run of this job whose failure is not later than
    this one, inside the window before it, and had been collected by as_of. A run counts
    once however many of its attempts failed.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT count(DISTINCT o.job_run_id)
            FROM failures f
            JOIN failures o ON o.job_id = f.job_id
                           AND o.job_run_id <> f.job_run_id
                           AND o.error_code = f.error_code
                           AND o.resource_key IS NOT DISTINCT FROM f.resource_key
                           AND COALESCE(o.failed_at, o.collected_at)
                               >  COALESCE(f.failed_at, f.collected_at) - make_interval(secs => %s)
                           AND COALESCE(o.failed_at, o.collected_at)
                               <= COALESCE(f.failed_at, f.collected_at)
                           AND o.collected_at <= %s
            WHERE f.failure_id = %s""", (window_s, as_of, failure_id))
        n = cur.fetchone()[0]
    conn.commit()
    return n


def escalate_incident(conn, incident_id: int, failure_id: int) -> bool:
    """Mark that an incident's failures stopped being re-run, by this failure's decision.

    Returns:
        True if this call is the first to say so: the one alert for the escalation.
    """
    with conn.cursor() as cur:
        cur.execute("""UPDATE incident SET escalated_at = now(), escalated_failure_id = %s
                       WHERE incident_id = %s AND escalated_at IS NULL
                       RETURNING incident_id""", (failure_id, incident_id))
        first = cur.fetchone() is not None
    conn.commit()
    return first


def add_incident_members(cur, incident_id: int, failure_ids: list[int]) -> tuple[int, float]:
    """Join failures to an incident under the caller's lock and score new members."""
    for fid in failure_ids:
        cur.execute("""INSERT INTO incident_member (incident_id, failure_id, method)
                       VALUES (%s,%s,'rule') ON CONFLICT DO NOTHING""", (incident_id, fid))
    cur.execute("SELECT count(*) FROM incident_member WHERE incident_id = %s", (incident_id,))
    size = cur.fetchone()[0]
    confidence = round(1 - 1 / size, 3)
    cur.execute("UPDATE incident SET confidence = %s WHERE incident_id = %s",
                (confidence, incident_id))
    cur.execute("""UPDATE incident_member SET confidence = %s
                   WHERE incident_id = %s AND confidence IS NULL""", (confidence, incident_id))
    return size, confidence


def group_by_resource(conn, failure_id: int, as_of, window_s: int, by_job: bool = False) -> dict:
    """Group a failure with earlier ones of the same error type on the same resource.

    The resource is what the failure points at (failures.resource_key): a file it could
    not open, an address that refused it. Whose task, run or job type it was does not
    matter: one unreadable file failing a task every hour is one thing to look at.

    It has to be the same scheduler deployment, though (the unit's cluster): a path or
    a loopback address names a different thing on another host.

    Looks only at the past: failures with this error_code and this key, not later than
    this one, that had been collected by as_of. The failure joins the open incident of
    that key if one of its members failed inside the window before it. Otherwise, if
    another such failure is inside the window, the two open a new incident. A failure
    with no earlier one in the window stays alone: its own alert is the first word, and
    it is the one alert of the incident the next failure opens. So nobody who joins or
    opens a resource incident alerts again.

    With by_job the group is this job's own failures of one error type, for a failure
    that points at no resource: the key is 'job:<job_id>' and the match is the job, not
    failures.resource_key. Used when such a failure recurs across runs.

    Returns:
        {"resource_key": the key or None, "others": earlier failures in the window,
         "incident_id": the incident or None, "members": its size, "confidence": its
         confidence (1 - 1/members, a placeholder), "alert": always False with an
         incident; without one the caller's own alert stands}
    """
    out = {"resource_key": None, "others": 0, "incident_id": None, "members": 0,
           "confidence": None, "alert": False}
    with conn.cursor() as cur:
        cur.execute("""SELECT error_code, resource_key, COALESCE(failed_at, collected_at),
                              unit_cluster, job_id
                       FROM failures WHERE failure_id = %s""", (failure_id,))
        row = cur.fetchone()
        if not row or not (row[4] if by_job else row[1]):
            conn.commit()
            return out
        code, key, at, cluster, job_id = row
        if by_job:
            key = f"job:{job_id}"
        out["resource_key"] = key
        # Two failures judged at the same moment must not open two incidents.
        cur.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                    (_INCIDENT_LOCK + 1, f"{cluster}|{code}|{key}"))
        cur.execute("""
            SELECT o.failure_id, COALESCE(o.failed_at, o.collected_at)
            FROM failures o
            WHERE o.error_code = %s AND o.failure_id <> %s
              AND CASE WHEN %s THEN o.job_id = %s AND o.resource_key IS NULL
                       ELSE o.resource_key = %s AND o.unit_cluster IS NOT DISTINCT FROM %s END
              AND COALESCE(o.failed_at, o.collected_at) >  %s - make_interval(secs => %s)
              AND COALESCE(o.failed_at, o.collected_at) <= %s          -- the past only
              AND o.collected_at <= %s                                 -- had arrived
            ORDER BY 2""", (code, failure_id, by_job, job_id, key, cluster, at, window_s,
                            at, as_of))
        earlier = cur.fetchall()
        out["others"] = len(earlier)
        if not earlier:
            conn.commit()
            return out
        cur.execute("""
            SELECT i.incident_id FROM incident i
            WHERE i.error_code = %s AND i.resource_key = %s
              AND i.closed_at IS NULL AND i.status IN ('suspected', 'confirmed')
              AND EXISTS (SELECT 1 FROM incident_member m
                          WHERE m.incident_id = i.incident_id AND m.failure_id = ANY(%s))
            ORDER BY i.incident_id DESC LIMIT 1""", (code, key, [r[0] for r in earlier]))
        row = cur.fetchone()
        if row:
            incident_id = row[0]
        else:
            # Opened as of its first member, whose own alert already went out.
            cur.execute("""INSERT INTO incident (error_code, resource_key, status, opened_at,
                                                 alerted_at)
                           VALUES (%s, %s, 'suspected', %s, %s) RETURNING incident_id""",
                        (code, key, earlier[0][1], earlier[0][1]))
            incident_id = cur.fetchone()[0]
        size, confidence = add_incident_members(cur, incident_id, [r[0] for r in earlier] + [failure_id])
        out.update(incident_id=incident_id, members=size, confidence=confidence)
    conn.commit()
    return out


# ---------------------------------------------------------------- pauses and budgets

def _expire_pauses(cur) -> None:
    """End the pauses whose time has passed, so the unique 'one active per scope' holds."""
    cur.execute("""UPDATE pause SET resumed_at = expires_at, resumed_by = 'expired'
                   WHERE resumed_at IS NULL AND expires_at IS NOT NULL
                     AND expires_at <= clock_timestamp()""")


def add_pause(conn, scope: str, target: str, reason: str, by: str, expires_s: float | None = None,
              source: str = "manual") -> tuple[dict, bool]:
    """Pause automatic re-runs for a scope ('global', 'dag' or 'error_type').

    Returns:
        (the active pause row, True if this call made it). A scope that is already paused
        keeps its pause; the call changes nothing.
    """
    target = "" if scope == "global" else target
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT pg_advisory_xact_lock(7203951126)")
        _expire_pauses(cur)
        cur.execute("""
            INSERT INTO pause (scope, target, reason, paused_by, source, expires_at)
            VALUES (%s, %s, %s, %s, %s,
                    CASE WHEN %s::float8 IS NULL THEN NULL
                         ELSE clock_timestamp() + make_interval(secs => %s::float8) END)
            ON CONFLICT (scope, target) WHERE resumed_at IS NULL DO NOTHING
            RETURNING *""", (scope, target, reason, by, source, expires_s, expires_s))
        row = cur.fetchone()
        made = row is not None
        if row is None:
            cur.execute("SELECT * FROM pause WHERE scope = %s AND target = %s "
                        "AND resumed_at IS NULL", (scope, target))
            row = cur.fetchone()
    conn.commit()
    return dict(row), made


def end_pause(conn, scope: str | None, target: str, by: str) -> int:
    """Resume: end the active pause of one scope, or of every scope when `scope` is None.
    Returns how many pauses were ended."""
    with conn.cursor() as cur:
        _expire_pauses(cur)
        cur.execute("""UPDATE pause SET resumed_at = clock_timestamp(), resumed_by = %s
                       WHERE resumed_at IS NULL AND (%s::text IS NULL OR (scope = %s AND target = %s))""",
                    (by, scope, scope, "" if scope == "global" else target))
        n = cur.rowcount
    conn.commit()
    return n


def list_pauses(conn, since_days: float | None = None) -> list[dict]:
    """Active pauses, newest first; with `since_days` also those that ended in that time."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        _expire_pauses(cur)
        cur.execute("""SELECT * FROM pause
                       WHERE resumed_at IS NULL
                          OR (%s::float8 IS NOT NULL
                              AND resumed_at > clock_timestamp() - %s::float8 * interval '1 day')
                       ORDER BY pause_id DESC""", (since_days, since_days))
        rows = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def govern_snapshot(conn, workflow_id: str, error_code: str | None, env: str,
                    trip_window_s: float, exclude=None) -> dict:
    """What the kill switch and the budgets read for one decision that would re-run.

    Returns:
        pauses: the active pauses that cover this DAG and error type (any scope);
        reruns: automatic re-runs decided in the last hour and day, {global_hour,
            global_day, dag_hour, dag_day} (decisions recorded as 'observe' do not count);
        adjusts: the memory-like settings raised in the last hour, [(path, from, to)];
        failing_jobs: distinct jobs with a failure stored within `trip_window_s`.
    Rows are read as of the database's clock.
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        _expire_pauses(cur)
        cur.execute("""SELECT * FROM pause WHERE resumed_at IS NULL AND
                         (scope = 'global' OR (scope = 'dag' AND target = %s)
                          OR (scope = 'error_type' AND target = %s))
                       ORDER BY pause_id""", (workflow_id, error_code or ""))
        pauses = [dict(r) for r in cur.fetchall()]
        cur.execute("""
            SELECT count(*) FILTER (WHERE greatest(d.decided_at, rc.claimed_at) > clock_timestamp() - interval '1 hour') AS global_hour,
                   count(*) AS global_day,
                   count(*) FILTER (WHERE j.workflow_id = %s AND greatest(d.decided_at, rc.claimed_at) > clock_timestamp() - interval '1 hour') AS dag_hour,
                   count(*) FILTER (WHERE j.workflow_id = %s) AS dag_day
            FROM decision d LEFT JOIN rerun_claim rc USING (decision_id)
            JOIN outcome o ON o.decision_id = d.decision_id AND o.env = %s
            JOIN failures f ON f.failure_id = d.failure_id
            LEFT JOIN job j ON j.job_id = f.job_id
            WHERE (d.action <> 'escalate' OR rc.claim_id IS NOT NULL)
              AND d.decision_id IS DISTINCT FROM %s AND d.mode <> 'observe'
              AND greatest(d.decided_at, rc.claimed_at) > clock_timestamp() - interval '1 day'""",
                    (workflow_id, workflow_id, env, exclude))
        reruns = dict(cur.fetchone())
        cur.execute("""
            SELECT c.target_path, c.from_value, c.to_value
            FROM decision d
            JOIN outcome o ON o.decision_id = d.decision_id AND o.env = %s
            JOIN candidate c ON c.candidate_id = d.candidate_id
            WHERE d.action = 'adjust' AND d.mode <> 'observe'
              AND d.decision_id IS DISTINCT FROM %s
              AND d.decided_at > clock_timestamp() - interval '1 hour'""", (env, exclude))
        adjusts = [(r["target_path"], r["from_value"], r["to_value"]) for r in cur.fetchall()]
        cur.execute("""SELECT count(DISTINCT job_id) AS n FROM failures
                       WHERE job_id IS NOT NULL
                         AND collected_at > clock_timestamp() - make_interval(secs => %s::float8)""",
                    (trip_window_s,))
        failing = cur.fetchone()["n"]
    conn.commit()
    return {"pauses": pauses, "reruns": reruns, "adjusts": adjusts, "failing_jobs": failing}


# ---------------------------------------------------------------- re-run claims

def claim_rerun(conn, decision_id: int, ids: Ids, run, via: str, by: str) -> dict:
    """Claim the one re-run of a failed attempt (rerun_guard.py).

    Returns:
        Only the first caller wins. Legacy retry rows also block replay.
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            INSERT INTO rerun_claim (decision_id, job_run_id, try_number, generation, via,
                                     claimed_by)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING RETURNING claim_id""",
                    (decision_id, ids.job_run_id, run.attempt, run.generation, via, by))
        row = cur.fetchone()
        if row is None:
            cur.execute("""SELECT * FROM rerun_claim WHERE decision_id = %s
                              OR (job_run_id = %s AND try_number = %s AND generation = %s)
                           ORDER BY claim_id LIMIT 1""",
                        (decision_id, ids.job_run_id, run.attempt, run.generation))
            existing = dict(cur.fetchone())
            conn.commit()
            return {"claimed": False, "existing": existing}
    conn.commit()
    return {"claimed": True, "claim_id": row["claim_id"]}


def finish_claim(conn, claim_id: int, state: str, detail: str = "") -> None:
    """Record how a claimed re-run ended: 'done', 'refused' or 'retry'."""
    with conn.cursor() as cur:
        cur.execute("""UPDATE rerun_claim SET state = %s, detail = %s, finished_at = now()
                       WHERE claim_id = %s""", (state, detail[:500], claim_id))
    conn.commit()


def verification_for(conn, ids, run):
    with conn.cursor() as cur:
        cur.execute("""SELECT to_jsonb(a)->'verification' FROM attempt a
                       WHERE job_run_id=%s AND generation=%s AND try_number=%s""",
                    (ids.job_run_id, run.generation, run.attempt))
        row = cur.fetchone()
        return row and row[0]
