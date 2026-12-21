"""Late recovery: keep a task alive past its retries while the cause is transient, and
start again the downstream tasks an earlier failure left upstream_failed.
See docs/late-recovery.md.

Off until REMEDIATOR_RECOVER_FOR names how long to keep trying. Only for a task marked
safe to re-run, and only for a failure whose rule says "run it again unchanged".

The waiting is Airflow's own reschedule (RetryDecision.reschedule, Airflow 3.4): no retry
is used, downstream tasks wait, and nothing has to be cleared. The deadline and the count
of late runs are in the ledger, so a restart of any process changes neither.
"""
from __future__ import annotations

import datetime
import logging
import time

from remediator import config, core, governor, ledger, rules

log = logging.getLogger(__name__)

# Waits double from the failure's own wait up to this, so a long outage is noticed to be
# over within ten minutes
MAX_WAIT_S = 600
MIN_WAIT_S = 30
# A second bound beside the deadline
MAX_RUNS = 100
# A task stuck on something is re-run once by its rule; hours of that helps nobody
NOT_TRANSIENT = frozenset(("timeout_hung",))


def window_s() -> float | None:
    """REMEDIATOR_RECOVER_FOR in seconds; None when late recovery is off."""
    try:
        return governor.parse_duration(config.RECOVER_FOR)
    except ValueError as exc:
        log.warning("REMEDIATOR_RECOVER_FOR: %s; late recovery is off", exc)
        return None


def supported() -> bool:
    """True when this Airflow can reschedule from a retry policy (3.4 and later)."""
    from airflow.sdk import RetryDecision
    return hasattr(RetryDecision, "reschedule")


def wait_s(base: float, runs: int, left: float) -> int:
    """The wait before late run `runs + 1`: `base`, doubled each time up to MAX_WAIT_S
    (never below `base`), and never past the deadline."""
    base = max(base, MIN_WAIT_S)
    grown = min(base * 2 ** min(runs, 20), max(base, MAX_WAIT_S))
    return max(1, int(min(grown, left)))


def newest_failure(run, runs: int, exception) -> tuple[dict, dict] | None:
    """(evidence, classification) of the newest failure in the attempt's log, or None when
    it is not there. A rescheduled task's runs share one log, so only what follows the
    previous failure is read. A late run on another worker may find only its own lines
    (no shared log directory), so the failure is also known by its message."""
    from remediator import jobtypes
    from remediator.jobtypes import airflow_task, tasklog
    jt = jobtypes.get("airflow_task")
    name = tasklog.unit_name(run)
    want = tasklog.scrub(str(exception or "")[:200])[:40]
    end = time.monotonic() + config.POLICY_LOG_WAIT_S
    while True:
        records = tasklog.read(name)
        marks = [i for i, r in enumerate(records)
                 if tasklog.task_failed(r) and r.get("event") == tasklog.FAILED_EVENT]
        late = time.monotonic() >= end
        if marks:
            segment = records[marks[-2] + 1:] if len(marks) > 1 else records
            task = airflow_task.task_signals(segment)
            if len(marks) > runs:
                break
            # A worker that has only its own lines never counts that many. Only after the
            # wait, since a command's failure reads the same on every run
            if late and want and str(task.get("message") or "")[:40] == want:
                break
        if late:
            return None
        time.sleep(0.2)
    ev = jt.collect(name)
    ev["task"] = task
    ev["resource"] = airflow_task.resource_of(task, run.workflow_id)
    return ev, jt.classify(ev)


def _row(conn, job_run_id: int, try_number: int) -> dict | None:
    with conn.cursor() as cur:
        cur.execute("""SELECT runs, state, extract(epoch FROM deadline - clock_timestamp())
                       FROM recovery WHERE job_run_id = %s AND try_number = %s""",
                    (job_run_id, try_number))
        got = cur.fetchone()
    conn.commit()
    return {"runs": got[0], "state": got[1], "left": float(got[2])} if got else None


def _budget(conn, snap: dict, dag: str) -> str | None:
    """Why no new late recovery may start: one counts as one automatic re-run toward the
    budgets (docs/safety-limits.md), however many late runs it takes."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT count(*) FILTER (WHERE r.started_at > clock_timestamp() - interval '1 hour'),
                   count(*),
                   count(*) FILTER (WHERE j.workflow_id = %s AND
                                    r.started_at > clock_timestamp() - interval '1 hour'),
                   count(*) FILTER (WHERE j.workflow_id = %s)
            FROM recovery r JOIN job_run jr USING (job_run_id) JOIN job j USING (job_id)
            WHERE r.started_at > clock_timestamp() - interval '1 day'""", (dag, dag))
        hour, day, dag_hour, dag_day = cur.fetchone()
    conn.commit()
    r = snap["reruns"]
    for used, limit, what in (
            (r["global_hour"] + hour, config.BUDGET_RERUNS_PER_HOUR, "the last hour"),
            (r["global_day"] + day, config.BUDGET_RERUNS_PER_DAY, "the last day"),
            (r["dag_hour"] + dag_hour, config.BUDGET_DAG_RERUNS_PER_HOUR,
             f"the last hour for DAG {dag}"),
            (r["dag_day"] + dag_day, config.BUDGET_DAG_RERUNS_PER_DAY,
             f"the last day for DAG {dag}")):
        if limit > 0 and used >= limit:
            return f"re-run budget used up: {used} in {what} (limit {limit})"
    return None


def _run_ends_in(context) -> float | None:
    """Seconds until the DAG run's dagrun_timeout, or None without one."""
    try:
        dag = context.get("dag") or context["ti"].task.dag
        limit = dag.dagrun_timeout
        start = context["dag_run"].start_date
        if not limit or not start:
            return None
        return (start + limit - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
    except Exception:                          # noqa: BLE001 - then the scheduler decides
        return None


def _note(conn, job_run_id: int, try_number: int, state: str, reason: str) -> None:
    with conn.cursor() as cur:
        cur.execute("""UPDATE recovery SET state = %s, reason = %s, updated_at = clock_timestamp()
                       WHERE job_run_id = %s AND try_number = %s""",
                    (state, reason, job_run_id, try_number))
    conn.commit()


def plan(run, d: core.Decision, context, exception):
    """What a task with no retry left does instead of failing.

    Args:
        run: the failed attempt. d: the decision made for this try.

    Returns:
        A RetryDecision (reschedule, or fail when a recovery that had started stops), or
        None when late recovery has nothing to do with this failure.
    """
    total = window_s()
    if not total or not context or not supported():
        return None
    from airflow.sdk import RetryDecision
    from remediator.adapters.airflow import own_delay, tell_held
    conn = ledger.connect()
    try:
        ids = ledger.ensure_run(conn, run)
        row = _row(conn, ids.job_run_id, run.attempt)
        # A hold, a pause or a judge's no on the first failure of this try stands
        if not row and not (d.retry or d.airflow_decides):
            return None
        now = ledger.now(conn)
        rerun = ledger.rerun_safety(conn, ids.job_id, now)
        outputs = core._outputs(conn, ids.job_id, now, log.info)
        if not core.marked_safe_to_rerun((rerun or {}).get("rerun_safe"), outputs):
            why = "the task is not marked safe to re-run"
            code, sug, base = d.error_code, {}, None
        else:
            found = newest_failure(run, row["runs"] if row else 0, exception)
            if found is None:
                why, code, sug, base = "the newest failure is not in the task log", None, {}, None
            else:
                ev, cls = found
                code = cls["error_code"]
                from remediator import jobtypes
                sug = core._suggest(conn, jobtypes.get("airflow_task"), cls, ev["config"],
                                    ledger.read_overrides(conn, ids))[0]
                why = None
                if (sug.get("action") not in rules.AS_IS or code in core.DETERMINISTIC
                        or code in NOT_TRANSIENT):
                    why = f"{code}: not a transient failure"
                own = own_delay(context)
                base = max(own.total_seconds() if own else 0, sug.get("delay_s") or 0)

        dag = run.workflow_id or ""
        snap = None
        if not why:
            snap = ledger.govern_snapshot(conn, dag, code, config.ENV,
                                          max(config.TRIP_WINDOW_S, 1), exclude=d.decision_id)
            person = next((p for p in snap["pauses"] if p["source"] != "auto"), None)
            if person:
                why = f"paused: {person.get('reason') or 'by a person'}"
            elif not row:
                why = _budget(conn, snap, dag)
        left = row["left"] if row else total
        if not why and left <= 0:
            why = f"the deadline passed (REMEDIATOR_RECOVER_FOR={config.RECOVER_FOR})"
        if not why and row and row["runs"] >= MAX_RUNS:
            why = f"{MAX_RUNS} late runs made"

        wait = None
        if not why:
            wait = wait_s(base, row["runs"] if row else 0, left)
            # An automatic pause (many jobs failed at once) is waited out, not run into
            auto = [p["expires_at"] for p in snap["pauses"] if p.get("expires_at")]
            if auto:
                until = (max(auto) - ledger.now(conn)).total_seconds() + 1
                if until > left:
                    why = "paused automatically until after the deadline"
                wait = max(wait, int(until))
        if not why:
            ends = _run_ends_in(context)
            if ends is not None and ends <= wait:
                why = "the DAG run would pass its dagrun_timeout while waiting"

        if why:
            if not row:
                log.info("remediator: no late recovery: %s", why)
                return None
            _note(conn, ids.job_run_id, run.attempt, "gave_up", why)
            log.warning("remediator: late recovery stops after %s late run(s): %s",
                        row["runs"], why)
            tell_held(run, d, f"late recovery stopped: {why}")
            return RetryDecision.fail(reason=f"late recovery stopped: {why}")

        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO recovery (job_run_id, try_number, failure_id, runs, deadline)
                VALUES (%s, %s, %s, 1, clock_timestamp() + make_interval(secs => %s::float8))
                ON CONFLICT (job_run_id, try_number) DO UPDATE
                  SET runs = recovery.runs + 1, state = 'waiting',
                      updated_at = clock_timestamp()
                RETURNING runs, deadline""",
                        (ids.job_run_id, run.attempt, d.failure_id, total))
            runs, deadline = cur.fetchone()
        conn.commit()
    finally:
        conn.close()
    reason = (f"{code}: late run {runs} in {wait}s; keeps trying until "
              f"{deadline:%Y-%m-%d %H:%M:%S %Z}")
    log.warning("remediator: no retry left, but the failure is transient and the task is "
                "marked safe to re-run. %s", reason)
    # Airflow's own bounds, should the ledger's row ever be lost
    return RetryDecision.reschedule(
        datetime.timedelta(seconds=wait), max_reschedules=MAX_RUNS,
        reschedule_timeout=datetime.timedelta(seconds=total + MAX_WAIT_S), reason=reason)


def before_run(context) -> bool:
    """pre_execute: a late run does not start once a person paused re-runs.

    Returns:
        True for a late run of a recovery. The check of the claimed re-run (before_retry)
        was made when its try first started and does not apply to it: by now the claim is
        that of an earlier try, which the check would refuse as stale."""
    if not window_s() or not context.get("task_reschedule_count"):
        return False
    from airflow.sdk.exceptions import AirflowFailException
    ti = context["ti"]
    why = None
    try:
        conn = ledger.connect()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT v.job_run_id FROM recovery v JOIN job_run r USING (job_run_id)
                    JOIN job j USING (job_id)
                    WHERE j.scheduler = %s AND j.workflow_id = %s AND j.task_id = %s
                      AND r.external_run_id = %s AND r.map_index = %s
                      AND v.try_number = %s AND v.state = 'waiting'""",
                            (config.SCHEDULER, ti.dag_id, ti.task_id, ti.run_id,
                             ti.map_index, ti.try_number))
                got = cur.fetchone()
            conn.commit()
            if not got:
                return False
            snap = ledger.govern_snapshot(conn, ti.dag_id, None, config.ENV,
                                          max(config.TRIP_WINDOW_S, 1))
            person = next((p for p in snap["pauses"] if p["source"] != "auto"), None)
            if person:
                why = f"paused: {person.get('reason') or 'by a person'}"
                _note(conn, got[0], ti.try_number, "gave_up", why)
        finally:
            conn.close()
    except Exception as exc:                   # noqa: BLE001 - the task is marked safe
        log.warning("remediator: could not check for a pause (%s)", type(exc).__name__)
        return False
    if why:
        raise AirflowFailException(f"remediator: late recovery stopped: {why}")
    return True


# ---------------------------------------------------------------- after a success

# A task with one of these rules that is upstream_failed runs once its upstreams succeeded
RESTARTABLE = {"all_success": {"success"},
               "none_failed": {"success", "skipped"},
               "none_failed_min_one_success": {"success", "skipped"}}


def to_restart(recovered: str, graph: dict, states: dict, may_run) -> list[str]:
    """The downstream tasks of `recovered` to clear.

    Args:
        graph: task_id -> (upstream task_ids, trigger rule), for every task of the DAG.
        states: task_id -> the set of states of its task instances in this run.
        may_run: task_id -> bool, False for a task that must not be started again.

    Only a task that is upstream_failed, and whose every upstream succeeded (or was skipped,
    where its trigger rule allows that) or is itself cleared here. A task that ran, is
    running, was skipped or was set to failed by a person is never touched; one with a
    second failed upstream waits for that one.
    """
    out: list[str] = []
    ok = {recovered}
    while True:
        more = []
        for task, (ups, rule) in sorted(graph.items()):
            fine = RESTARTABLE.get(rule)
            if (task in ok or not fine or states.get(task) != {"upstream_failed"}
                    or not ok.intersection(ups) or not may_run(task)):
                continue
            if all(u in ok or (states.get(u) and states[u] <= fine) for u in ups):
                more.append(task)
        if not more:
            return out
        out += more
        ok.update(more)


def succeeded(context) -> None:
    """on_success_callback of a covered task: close its late recovery, and start again the
    downstream tasks an earlier failure of this run left upstream_failed. Never raises."""
    try:
        if not window_s():
            return
        ti = context["ti"]
        late = context.get("task_reschedule_count")
        if ti.try_number <= 1 and not late:
            return                             # it never failed
        conn = ledger.connect()
        try:
            job_run_id = _close(conn, ti)
            # A task that stayed alive never made anything upstream_failed
            if job_run_id and ti.try_number > 1:
                _restart(conn, context, job_run_id)
        finally:
            conn.close()
    except Exception as exc:                   # noqa: BLE001 - the task did succeed
        log.warning("remediator: could not follow up on this success (%s: %s)",
                    type(exc).__name__, str(exc)[:300])


def _close(conn, ti) -> int | None:
    """The ledger's job_run_id of a task that failed before, with its recovery marked
    recovered; None for a run the ledger saw no failure of."""
    with conn.cursor() as cur:
        cur.execute("""SELECT r.job_run_id FROM job_run r JOIN job j USING (job_id)
                       WHERE j.scheduler = %s AND j.workflow_id = %s AND j.task_id = %s
                         AND r.external_run_id = %s AND r.map_index = %s""",
                    (config.SCHEDULER, ti.dag_id, ti.task_id, ti.run_id, ti.map_index))
        got = cur.fetchone()
        if got:
            cur.execute("""UPDATE recovery SET state = 'recovered', updated_at = clock_timestamp()
                           WHERE job_run_id = %s AND try_number = %s""",
                        (got[0], ti.try_number))
    conn.commit()
    return got[0] if got else None


def _declared(conn, dag_id: str, task_id: str) -> str | None:
    """The file's or the tag's answer to "may this run again": 'yes', 'no' or None."""
    with conn.cursor() as cur:
        cur.execute("""SELECT job_id FROM job WHERE scheduler = %s AND workflow_id = %s
                       AND task_id = %s""", (config.SCHEDULER, dag_id, task_id))
        got = cur.fetchone()
    conn.commit()
    if not got:
        return None
    safety = (ledger.rerun_safety(conn, got[0], ledger.now(conn)) or {}).get("rerun_safe")
    outputs = core._outputs(conn, got[0], ledger.now(conn), log.info)
    if safety == "yes" and not core.marked_safe_to_rerun(safety, outputs):
        return "no"
    return safety if safety in ("yes", "no") else None


def _listed(dag_id: str, run_id: str) -> dict[str, set[str]]:
    from remediator.jobtypes import airflow_api
    states: dict[str, set[str]] = {}
    offset = 0
    while True:
        got = airflow_api.get(f"/api/v2/dags/{airflow_api._q(dag_id)}/dagRuns/"
                              f"{airflow_api._q(run_id)}/taskInstances",
                              [("limit", "100"), ("offset", str(offset))])
        page = (got or {}).get("task_instances") or []
        for t in page:
            states.setdefault(t["task_id"], set()).add(t.get("state") or "none")
        offset += len(page)
        if not page or offset >= got.get("total_entries", 0):
            return states


def _restart(conn, context, job_run_id: int) -> None:
    from remediator.jobtypes import airflow_api
    from remediator.policy_scope import marked_safe
    ti = context["ti"]
    task = context.get("task") or ti.task
    dag = context.get("dag") or task.dag
    if not task.downstream_task_ids:
        return
    tags = getattr(dag, "tags", None) or ()

    def may_run(task_id: str) -> bool:
        said = _declared(conn, ti.dag_id, task_id)
        return said != "no" and (said == "yes" or marked_safe(task_id, tags))

    if not may_run(ti.task_id):
        return
    if not config.AIRFLOW_API_URL:
        log.warning("remediator: REMEDIATOR_AIRFLOW_API_URL is not set, so downstream tasks "
                    "an earlier failure stopped are not started again "
                    "(docs/late-recovery.md)")
        return
    ends = _run_ends_in(context)
    if ends is not None and ends <= 0:
        log.info("remediator: the DAG run is past its dagrun_timeout; downstream left as it is")
        return
    states = _listed(ti.dag_id, ti.run_id)
    # This instance succeeded, whether or not the API says so yet; other map indexes of the
    # same task have to have succeeded too
    mine = [s for s in states.get(ti.task_id, set()) if s not in ("success", "running")]
    if mine:
        return
    states[ti.task_id] = {"success"}
    graph = {t.task_id: (set(t.upstream_task_ids), str(getattr(t.trigger_rule, "value",
                                                              t.trigger_rule)))
             for t in dag.tasks}
    tasks = to_restart(ti.task_id, graph, states, may_run)
    if not tasks:
        return
    snap = ledger.govern_snapshot(conn, ti.dag_id, None, config.ENV,
                                  max(config.TRIP_WINDOW_S, 1))
    why = (f"paused: {snap['pauses'][0].get('reason') or 'by a person'}" if snap["pauses"]
           else _budget(conn, snap, ti.dag_id))
    if not why:
        got = airflow_api.get(f"/api/v2/dags/{airflow_api._q(ti.dag_id)}")
        if (got or {}).get("is_paused"):
            why = "the DAG is paused in Airflow"
    if why:
        log.warning("remediator: downstream not started again (%s): %s", why, ", ".join(tasks))
        return
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO downstream_restart (job_run_id, try_number, tasks)
                       VALUES (%s, %s, %s) ON CONFLICT DO NOTHING""",
                    (job_run_id, ti.try_number, ",".join(tasks)))
        claimed = cur.rowcount == 1
    conn.commit()
    if not claimed:
        return
    state = "failed"
    try:
        airflow_api.post(f"/api/v2/dags/{airflow_api._q(ti.dag_id)}/clearTaskInstances", {
            "dry_run": False, "dag_run_id": ti.run_id, "task_ids": tasks, "only_failed": True,
            "include_downstream": False, "include_upstream": False, "include_future": False,
            "include_past": False, "reset_dag_runs": True})
        state = "done"
        log.warning("remediator: started again the downstream task(s) this task's earlier "
                    "failure stopped: %s", ", ".join(tasks))
    finally:
        with conn.cursor() as cur:
            cur.execute("""UPDATE downstream_restart SET state = %s
                           WHERE job_run_id = %s AND try_number = %s""",
                        (state, job_run_id, ti.try_number))
        conn.commit()
