"""The side judge: judge failures outside the task that failed (asynchronous mode).

In the synchronous mode (the default) a failed task is judged inside its own retry
policy: the worker slot is held while the evidence is collected, the rules are asked
and the decision is stored. In the asynchronous mode (REMEDIATOR_JUDGE_MODE=async, or
Remediate(mode="async")) the task only queues its failure and fails at once. This
process picks the queued failures up and, for each:

    1. judges it, as the retry policy would (core.judge; a job that timed out is read
       while it still runs)
    2. stops what is left of the attempt (core.stop_unit)
    3. re-runs the task if the decision is a re-run: asks the scheduler to clear the
       failed task instance, after the decision's delay for retry_after. The next try
       reads the override as any try does. An escalation is left failed. Right before,
       a pause is looked for, the task instance must still be failed and on the try the
       decision was made for, and the re-run is claimed in the ledger: one re-run per
       failed attempt, whoever else tries (rerun_guard.py, docs/rerun-guarantee.md).

    enqueue(run, signal)           from the retry policy: queue one failed attempt
    run_once(apply, limit)         judge what is due, return what was done
    serve(interval_s, apply)       run_once for ever, for a long-running worker

    remediator judge-pending [--observe] [--loop] [--interval S] [--limit N]

With `apply` False (--observe) the decision is recorded with mode 'observe', no
override is written and nothing is re-run: the asynchronous counterpart of `observe`.

A row is taken with FOR UPDATE SKIP LOCKED and held while it is worked on, so several
side judges can run against one ledger; one that dies releases its rows. Judging the
same failure twice returns the stored decision, so a row worked on twice decides once.

Only Airflow can be asked to re-run a task (airflow_api.clear_task, which needs
REMEDIATOR_AIRFLOW_API_URL and an account that may edit the DAG). For any other
scheduler the decision is recorded and the row says it was not applied.
"""
from __future__ import annotations

import datetime
import json
import time

from remediator import config, core, governor, ledger, rerun_guard

PENDING, JUDGED, DONE = "pending", "judged", "done"
_COLUMNS = ("queue_id", "scheduler", "workflow_id", "task_id", "job", "job_type", "run_key",
            "map_index", "try_number", "generation", "interval_start", "interval_end",
            "signal", "state", "tries", "decision_id", "action", "lineage")


def enqueue(run: core.RunIdentity, signal: str | None = None) -> int:
    """Queue one failed attempt for the side judge. Queuing it again changes nothing.

    Returns:
        the queue_id.

    Raises:
        NoRunIdentity: the scheduler gave no run id; such an attempt is not judged.
        psycopg2.Error, RuntimeError: the ledger could not be written; the caller
            falls back to the scheduler's own retry.
    """
    if not run.identified:
        raise core.NoRunIdentity(f"no run id for {run.job} attempt {run.attempt}: not queued")
    conn = ledger.connect()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO judge_queue (scheduler, workflow_id, task_id, job, job_type,
                    run_key, map_index, try_number, generation, interval_start,
                    interval_end, signal, lineage)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (scheduler, workflow_id, task_id, run_key, map_index,
                             try_number, generation)
                DO UPDATE SET signal = COALESCE(judge_queue.signal, EXCLUDED.signal)
                RETURNING queue_id""",
                (run.scheduler, run.workflow_id, run.task_id or run.job, run.job,
                 run.job_type, run.run_key, run.map_index, run.attempt, run.generation,
                 run.interval_start, run.interval_end, signal,
                 json.dumps({"upstream": list(run.upstream), "inlets": list(run.inlets),
                             "outlets": list(run.outlets)})))
            queue_id = cur.fetchone()[0]
        conn.commit()
        return queue_id
    finally:
        conn.close()


def enqueue_decided(run: core.RunIdentity, decision, signal: str | None = None) -> int:
    """Queue a re-run that is already decided: the attempt was judged in the task's own retry
    policy, but the task has no retries left, so the side judge clears it instead (after the
    decision's delay). The row starts `judged`: nothing is judged again.

    Returns:
        the queue_id.

    Raises:
        NoRunIdentity, psycopg2.Error, RuntimeError: as enqueue().
    """
    if not run.identified:
        raise core.NoRunIdentity(f"no run id for {run.job} attempt {run.attempt}: not queued")
    conn = ledger.connect()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO judge_queue (scheduler, workflow_id, task_id, job, job_type,
                    run_key, map_index, try_number, generation, interval_start,
                    interval_end, signal, lineage, state, decision_id, action, not_before)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'judged', %s, %s,
                        now() + make_interval(secs => %s))
                ON CONFLICT (scheduler, workflow_id, task_id, run_key, map_index,
                             try_number, generation)
                DO UPDATE SET signal = COALESCE(judge_queue.signal, EXCLUDED.signal)
                RETURNING queue_id""",
                (run.scheduler, run.workflow_id, run.task_id or run.job, run.job,
                 run.job_type, run.run_key, run.map_index, run.attempt, run.generation,
                 run.interval_start, run.interval_end, signal,
                 json.dumps({"upstream": list(run.upstream), "inlets": list(run.inlets),
                             "outlets": list(run.outlets)}),
                 decision.decision_id, decision.action, decision.delay_s or 0))
            queue_id = cur.fetchone()[0]
        conn.commit()
        return queue_id
    finally:
        conn.close()


def run_of(row: dict) -> core.RunIdentity:
    """Return the RunIdentity of a queued failure."""
    def iso(v):
        return v.isoformat() if hasattr(v, "isoformat") else v
    hints = row.get("lineage") or {}
    return core.RunIdentity(
        job=row["job"], run_key=row["run_key"], attempt=row["try_number"],
        upstream=tuple(hints.get("upstream") or ()), inlets=tuple(hints.get("inlets") or ()),
        outlets=tuple(hints.get("outlets") or ()),
        job_type=row["job_type"], scheduler=row["scheduler"],
        workflow_id=row["workflow_id"], task_id=row["task_id"],
        map_index=row["map_index"], generation=row["generation"],
        interval_start=iso(row.get("interval_start")), interval_end=iso(row.get("interval_end")))


def rerun(run: core.RunIdentity) -> str:
    """Ask the scheduler to run the task again; return what was done, in words.

    Raises:
        AirflowApiError: the scheduler could not be asked; the row is tried again.
    """
    if not run.scheduler.startswith("airflow"):
        return f"not re-run: the side judge cannot ask scheduler {run.scheduler} to re-run"
    from remediator.jobtypes import airflow_api
    cleared = airflow_api.clear_task(run.workflow_id, run.run_key, run.task_id, run.map_index)
    if not cleared:
        return "not re-run: the task instance was no longer failed (cleared by someone else?)"
    return f"re-run: cleared {len(cleared)} task instance(s) in Airflow"


def _paused(run: core.RunIdentity) -> str | None:
    """Why a re-run decided earlier must not be made now: a pause set since (the kill
    switch is read at the re-run too, for a retry_after that waited)."""
    earlier = core._stored_decision(run)
    conn = ledger.connect()
    try:
        return governor.paused_reason(conn, run, earlier.error_code if earlier else None)
    finally:
        conn.close()


def _begin(run: core.RunIdentity, decision_id: int | None) -> tuple[int | None, str | None]:
    """Everything that must hold right before a re-run is asked for.

    Returns:
        (claim_id, None) to go ahead (claim_id is None for a scheduler that is not asked),
        or (None, why) when the re-run must not be made. Raises when the scheduler or the
        ledger cannot be asked: the row is tried again later, nothing was re-run.
    """
    held = _paused(run)
    if held:                                         # paused since the decision was made
        return None, held
    if not run.scheduler.startswith("airflow"):
        return None, None                            # rerun() says it cannot ask
    if decision_id is None:
        return None, "the decision of this attempt is not known"
    from remediator.jobtypes import airflow_api
    why = rerun_guard.moved(airflow_api.task_instance(
        run.workflow_id, run.run_key, run.task_id, run.map_index), run.attempt)
    if why:
        return None, why
    return rerun_guard.claim(run, decision_id, rerun_guard.SIDE_JUDGE)


def _end(claim_id: int | None, state: str, detail: str = "") -> None:
    rerun_guard.finish(claim_id, state, detail)


def _make(run: core.RunIdentity, decision_id: int | None, rerun, log) -> str:
    """Re-run the task once: check, claim, ask the scheduler, write down what happened."""
    claim_id, why = _begin(run, decision_id)
    if why:
        log(f"{run.workflow_id}.{run.task_id} try {run.attempt}: not re-run: {why}")
        return f"not re-run: {why}"
    try:
        said = rerun(run)
    except Exception as exc:                         # noqa: BLE001
        _end(claim_id, "retry", f"{type(exc).__name__}: {exc}")
        raise
    _end(claim_id, "done" if said.startswith("re-run") else "refused", said)
    return said


def backoff_s(tries: int) -> int:
    """Seconds before a row whose work raised is tried again: 30s, doubling, at most 1h."""
    return min(30 * 2 ** max(tries - 1, 0), 3600)


def work(row: dict, apply: bool = True, log=print, rerun=rerun) -> dict:
    """Do what is left for one queued failure. Return the columns to update.

    A pending row is judged and its attempt stopped; a judged row (or one just judged)
    whose time has come is re-run. A step that raises leaves the row where it was, with
    the error and a later not_before; after config.SIDE_JUDGE_MAX_TRIES it is given up.
    """
    run = run_of(row)
    now = datetime.datetime.now(datetime.timezone.utc)
    upd: dict = {}
    try:
        if row["state"] == PENDING:
            d = core.judge(run, log=log, record_only=not apply, signal=row.get("signal"))
            upd.update(decision_id=d.decision_id, action=d.action)
            # The failure and its evidence are stored. What is left of the attempt is
            # stopped before anything re-runs it, as the retry policy does.
            try:
                core.stop_unit(run, log=log)
                still = None
            except Exception as exc:                 # noqa: BLE001
                still = f"{type(exc).__name__}: {exc}"
            if not d.retry:
                return {**upd, "state": DONE, "applied": f"escalated: {d.reason}"}
            if not apply:
                return {**upd, "state": DONE,
                        "applied": f"recorded only (observe): would {d.action}: {d.reason}"}
            if still:
                return {**upd, "state": DONE, "applied": (
                    f"not re-run ({d.reason}): the attempt's job could not be stopped: {still}")}
            upd.update(state=JUDGED, not_before=now + datetime.timedelta(
                seconds=d.delay_s or 0), tries=0, last_error=None)
            if d.delay_s:
                log(f"queue {row['queue_id']}: re-run in {d.delay_s}s")
                return upd
        return {**upd, "state": DONE,
                "applied": _make(run, upd.get("decision_id", row.get("decision_id")), rerun, log)}
    except Exception as exc:                         # noqa: BLE001
        tries = row["tries"] + 1
        why = f"{type(exc).__name__}: {exc}"[:1000]
        log(f"queue {row['queue_id']}: {why}")
        if tries >= config.SIDE_JUDGE_MAX_TRIES:
            return {**upd, "state": DONE, "tries": tries, "last_error": why,
                    "applied": f"given up after {tries} tries"}
        return {**upd, "tries": tries, "last_error": why,
                "not_before": now + datetime.timedelta(seconds=backoff_s(tries))}


def run_once(apply: bool = True, limit: int = 20, log=print, rerun=rerun) -> list[dict]:
    """Work on up to `limit` rows that are due, one at a time; return each row's result
    ({queue_id, job, try_number, state, action, applied, last_error})."""
    done = []
    conn = ledger.connect()
    try:
        for _ in range(limit):
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT {', '.join(_COLUMNS)} FROM judge_queue
                    WHERE state <> 'done' AND not_before <= now()
                    ORDER BY not_before, queue_id
                    LIMIT 1 FOR UPDATE SKIP LOCKED""")
                got = cur.fetchone()
                if not got:
                    conn.rollback()
                    break
                row = dict(zip(_COLUMNS, got))
                upd = work(row, apply, log, rerun)
                if upd.get("state") == DONE:
                    upd["done_at"] = datetime.datetime.now(datetime.timezone.utc)
                cols = sorted(upd)
                cur.execute(f"UPDATE judge_queue SET {', '.join(c + ' = %s' for c in cols)} "
                            "WHERE queue_id = %s", [upd[c] for c in cols] + [row["queue_id"]])
            conn.commit()
            out = {**row, **upd}
            log(f"queue {row['queue_id']} {row['job']} try {row['try_number']}: "
                f"{out['state']}" + (f" - {out['applied']}" if out.get("applied") else ""))
            done.append({k: out.get(k) for k in ("queue_id", "job", "try_number", "state",
                                                 "action", "applied", "last_error")})
    finally:
        conn.close()
    return done


def serve(interval_s: float = 15, apply: bool = True, limit: int = 20, log=print) -> None:
    """Run run_once for ever; sleep `interval_s` whenever nothing was due. A ledger
    that cannot be reached is logged and tried again."""
    while True:
        try:
            worked = run_once(apply, limit, log)
        except Exception as exc:                     # noqa: BLE001
            log(f"side judge: {type(exc).__name__}: {exc}")
            worked = []
        if not worked:
            time.sleep(interval_s)
