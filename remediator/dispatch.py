"""Revalidate a stored decision at the scheduler boundary."""
from __future__ import annotations

from psycopg2.extras import RealDictCursor

from remediator import atomic_batch, commit_check, config, core, governor, jobtypes, ledger, verification
from remediator.jobtypes import airflow_api


def decision(conn, did):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT d.*, c.target_path AS suggest_path, c.from_value AS suggest_from,
                   c.to_value AS suggest_to,
                   clock_timestamp() >= d.decided_at + coalesce(c.delay_s,0)*interval '1 second'
                       AS due, j.scheduler, j.workflow_id, j.task_id, f.job_name AS job,
                   f.job_type, f.job_kind, f.job_id, f.job_run_id, f.app_name,
                   f.unit_cluster, f.unit_namespace, f.unit_uid,
                   f.raw->'writes' AS previous_writes,
                   f.raw->'history'->'sql_writes' AS previous_targets,
                   r.external_run_id AS run_key, r.map_index,
                   to_jsonb(a)->'verification' AS verification, a.try_number AS attempt, a.generation, a.state, o.env,
                   a.unit_uid = f.unit_uid AND NOT EXISTS (
                       SELECT FROM attempt newer WHERE newer.job_run_id = r.job_run_id
                       AND (newer.generation,newer.try_number) > (a.generation,a.try_number)
                   ) AS current_attempt
            FROM decision d JOIN failures f USING (failure_id)
            JOIN job j USING (job_id) JOIN job_run r USING (job_id,job_run_id)
            JOIN attempt a USING (job_run_id,attempt_id)
            JOIN outcome o ON o.decision_id=d.decision_id
            LEFT JOIN candidate c ON c.candidate_id=d.candidate_id
            WHERE d.decision_id=%s""", (did,))
        return cur.fetchone()


def target(row):
    return {k: row[k] for k in ("scheduler", "workflow_id", "task_id", "job", "job_type",
                                 "job_kind", "run_key", "map_index", "attempt", "generation")}


def evidence(run, row, outputs):
    outputs = verification.for_run(outputs, row.get("verification"))
    if outputs is None or outputs != row["output_snapshot"]:
        return False, "output declaration missing or changed since judgment"
    jt = jobtypes.get(run.job_type)
    airflow_api.invalidate_log(row["app_name"])
    unit = jt.find(run, strict=True)
    if not unit or unit != row["app_name"]:
        return False, "failed unit missing or replaced"
    ev = jt.collect(unit, strict=True)
    if (ev.get("state") != "FAILED" or ev.get("live") or
            ledger.unit_of(ev) != (row["unit_cluster"], row["unit_namespace"], row["unit_uid"])):
        return False, "unit still running, replaced or failure unconfirmed"
    if len((ev.get("task") or {}).get("submits") or []) > 1:
        return False, "multiple Spark submissions in one attempt"
    w = core._written(jt, ev, jt.classify(ev))
    previous = row["previous_writes"] or {}
    if previous.get("state") == "finished":
        return False, "previously observed completed write"
    writes = ev.get("writes") or {}
    if writes.get("state") == "finished" or w["verdict"] == "some" or row["rerun_evidence"] in (
            "committed", "write_completed", "commit_logged"):
        return False, "write already observed"
    observed = (ev.get("history") or {}).get("sql_writes") or []
    observed = [*observed, *(row["previous_targets"] or [])]
    # A DAG's rerun-safe mark names no target: it covers whatever the task writes
    if not any(o["kind"] == "task" for o in outputs) and \
            set(map(tuple, observed)) - {(o["kind"], o["identifier"]) for o in outputs}:
        return False, "undeclared Spark write"
    proof = row.get("verification")
    if proof:
        if (not verification.matches(outputs, proof) or proof["result"] != "pristine"
                or (not proof.get("rc") and not atomic_batch.is_atomic(proof))
                or len((ev.get("task") or {}).get("submits") or []) != 1):
            return False, "output verification held: " + proof["result"]
        if atomic_batch.is_atomic(proof):
            if (observed or previous.get("state") == "started"
                    or not atomic_batch.history_matches(proof, writes)
                    or not atomic_batch.retryable(proof)):
                return False, "batch committed, conflicting or unavailable"
            return True, "atomic batch still pending"
        if proof.get("authority"):
            if not verification.absence(proof, outputs):
                return False, "final rejection or exclusive fence unavailable"
            return True, "terminal rejection and exclusive fence confirmed"
        if row["error_code"] in ("connection_lost", "commit_state_unknown"):
            return False, "late commit unresolved"
        if proof.get("prewrite") != w["code"]:
            return False, "pre-write evidence missing or changed"
    checks = [o for o in outputs if o["commit_check"] is not None]
    answer = "no configured commit check"
    if checks:
        verdict, answer = core._committed(jt, ev, run, checks, lambda _: None)
        if verdict != commit_check.NOT_COMMITTED:
            return False, answer or "commit check unavailable"
    detail = f"{w['code']}, {len(outputs)} outputs, {answer}"
    if w["code"] == "not_started":
        if previous.get("state") in ("started", "finished") or observed:
            return False, "conflicting launch evidence"
        if not (ev.get("task") or {}).get("not_started"):
            return False, "missing driver alone cannot prove non-execution"
        return True, detail
    if not outputs:
        return False, "no reviewed output scope"
    if (previous.get("state") != "started" and core.plan_covers(outputs) and w["verdict"] == "none" and
            w["code"] in ("no_write_query", "write_stage_not_started") and
            row["rerun_evidence"] not in ("write_stage_started", "commit_started",
                                           "command_ran", "side_effect_stage", "output_recorded")):
        return True, f"before write, external writes excluded, {detail}"
    if all(o["rerun_safe"] == "yes" and o["external_writes"] in ("none", "idempotent")
           for o in outputs):
        return True, f"all effects idempotent, {detail}"
    return False, f"external effects or late commit unresolved, {detail}"


# Why a recheck refused a re-run, when the reason is evidence that running again is wrong:
# a write, a commit that may have landed, a second run of the same attempt, a safety hold.
# Every other refusal only means the remediator cannot vouch for its own change.
RISK = ("previously observed completed write", "write already observed",
        "output verification held", "batch committed", "final rejection or exclusive fence",
        "late commit unresolved", "pre-write evidence", "unit still running",
        "re-run already claimed", "execution check already consumed", "paused (")


def risky(why: str) -> bool:
    """True when a refusal from validate() or claim() must also stop the scheduler's own
    retry. A pause the mass-failure trip made stops only the remediator's runs."""
    return why.startswith(RISK) and "automatic trip" not in why


def check(conn, run, did, via, approval, ti_facts=None):
    from remediator import rerun_guard
    row = decision(conn, did)
    if (not row or run.scheduler != config.SCHEDULER
            or any(getattr(run, k) != v for k, v in target(row).items())
            or row["env"] != config.ENV
            or row["mode"] == "observe" or not row["current_attempt"]
            or row["state"] != "FAILED" or run.job_kind != "batch"
            or run.attempt >= config.MAX_TRIES or not run.identified):
        return False, "stale or mismatched decision, attempt or retry limit"
    starting = via == "before_execute"
    if approval and not row["due"]:
        return False, "retry delay has not elapsed"
    if not starting and row["action"] == "escalate" and not approval:
        return False, "decision does not authorize this action"
    ids = ledger.Ids(row["job_id"], row["job_run_id"])
    if row["action"] == "escalate" and ledger.asis_retries(conn, ids, run) >= config.MAX_ASIS_RETRIES:
        return False, "as-is retry budget exhausted"
    outputs = ledger.job_outputs(conn, row["job_id"], ledger.now(conn))
    ok, detail = evidence(run, row, outputs)
    if not ok:
        return ok, detail
    # Inside the task, Airflow has already told the worker what the API would say: which
    # task instance it is and which try it is on. Outside it (the side judge), ask.
    ti = ti_facts or airflow_api.task_instance(run.workflow_id, run.run_key, run.task_id,
                                               run.map_index)
    if ti and type(ti.get("try_number")) is not int:
        return False, "scheduler try number missing or invalid"
    if starting and (not ti or ti.get("state") != "running"):
        return False, "new attempt not running"
    if (starting or via == rerun_guard.AIRFLOW_RETRY) and ti and ti.get("state") == "running":
        # The retry hook executes before the worker reports its failure.
        ti = dict(ti, state="failed")
    why = rerun_guard.moved(ti, run.attempt + int(starting))
    if why:
        return False, why
    for key, expected in (("dag_id", run.workflow_id), ("dag_run_id", run.run_key),
                          ("task_id", run.task_id), ("map_index", run.map_index)):
        if ti.get(key) != expected:
            return False, "scheduler returned a different task instance"
    hold = governor.check(conn, run, row, row, exclude=did)
    if hold:
        return False, hold.reason
    if starting:
        with conn.cursor() as cur:
            cur.execute("""SELECT FROM dispatch_audit WHERE decision_id=%s
                           AND via='before_execute'""", (did,))
            if cur.fetchone() is not None:
                return False, "execution check already consumed"
    if approval:
        with conn.cursor() as cur:
            cur.execute("""UPDATE review_action SET result='dispatching'
                WHERE decision_id=%s AND digest=%s AND purpose='approve'
                AND result='accepted' AND expires_at > clock_timestamp()
                RETURNING target""", (did, approval))
            if cur.fetchone() != (target(row),):
                return False, "approval expired, used or mismatched"
    return True, detail


def validate(conn, run, did, via, approval, ti_facts=None):
    # Session lock survives ledger commits. Held through the clear by the caller.
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(7203951126)")
    try:
        allowed, detail = check(conn, run, did, via, approval, ti_facts)
    except Exception as exc:
        conn.rollback()
        allowed, detail = False, f"recheck unavailable ({type(exc).__name__})"
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO dispatch_audit(decision_id,via,allowed,detail)
                        VALUES (%s,%s,%s,%s)""",
                    (did, "approval" if approval else via, allowed, detail))
    conn.commit()
    return None if allowed else detail
