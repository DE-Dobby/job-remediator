"""Airflow adapter: maps a task instance to a RunIdentity and Airflow's retry hook to
core.judge. Nothing here depends on the job type.

    run_identity(job, context)   Airflow context -> RunIdentity
    Remediate(job)               a RetryPolicy: judge the failure, then retry or fail

How a Decision maps onto Airflow 3.3's RetryDecision:

    adjust, retry   RetryDecision.retry()            the task's own retry_delay applies
    retry_after     RetryDecision.retry(delay=...)   stored as the task instance's
                                                     retry_delay_override for this retry
    escalate        RetryDecision.fail(reason=...)   the task fails; its on_failure
                                                     callbacks and alerts are the hand-off

An attempt Airflow gives no run id for is not judged: core.judge raises, Airflow logs
it and applies the task's own retry settings.

A task that ran past its `execution_timeout` fails with AirflowTaskTimeout. That is not
the job failing: it is judged with signal 'timeout' (signal_of), from the job as it
still runs. After any judgment a job that is still running is stopped
(core.stop_unit), so a re-run never starts next to the attempt it replaces. If it
cannot be stopped, the task is failed instead of re-run.

The delay only postpones the next attempt; it does not add attempts. Every retry kind
spends one of the task's `retries`.

In the asynchronous mode (mode="async", or REMEDIATOR_JUDGE_MODE=async) nothing is
judged here: the failure is queued for the side judge (sidejudge.py) and the task fails
at once, so the worker slot is not held while it is judged. The side judge re-runs the
task by clearing it; Airflow's `retries` are not used, REMEDIATOR_MAX_TRIES is the cap.
A failure that cannot be queued is left to the task's own retry settings, as one that
cannot be judged is. Trade-offs: docs/airflow.md, Judging outside the task.
"""
from __future__ import annotations

import datetime
import logging
import time

from airflow.sdk import RetryDecision, RetryPolicy
from airflow.sdk.exceptions import AirflowTaskTimeout

from remediator import config, core, input_size, rerun_guard, sidejudge
from remediator.errors import SourceUnavailable

log = logging.getLogger(__name__)


def _iso(value) -> str | None:
    return value.isoformat() if hasattr(value, "isoformat") else None


def _assets(items) -> tuple[str, ...]:
    """Return the URIs of the Assets in a task's inlets or outlets, sorted. Anything that
    is not an Asset (an alias, a plain object) is skipped: the graph needs a stable name."""
    try:
        return tuple(sorted({u for u in (getattr(a, "uri", None) for a in items or ())
                             if isinstance(u, str) and u}))
    except TypeError:
        return ()


def run_identity(job: str, context, try_number: int | None = None,
                 job_type: str = "spark", workflow_id: str | None = None,
                 task_id: str | None = None) -> core.RunIdentity:
    """Build the RunIdentity of the task instance in an Airflow context.

    The job is (this Airflow deployment, dag_id, task_id); the run adds the DAG run id
    and the map index. Without a DAG run id the identity has no run_key, and the core
    neither judges the attempt nor applies overrides to it.

    Args:
        job: job name (a label).
        context: Airflow task context; may be None inside a RetryPolicy.
        try_number: attempt number if the caller already has it, else read from the ti.
        job_type: which job type handles the job.
        workflow_id, task_id: dag_id and task_id if the caller knows them, else read
            from the context's task instance. The operator and its RetryPolicy must
            agree on them, or the policy looks for the unit under another name.
    """
    context = context or {}
    ti = context.get("ti")
    if try_number is None:
        try_number = ti.try_number
    if workflow_id is None:
        workflow_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", "")
    if task_id is None:
        task_id = getattr(ti, "task_id", None) or ""
    map_index = getattr(ti, "map_index", None)
    task = context.get("task") or getattr(ti, "task", None)
    return core.RunIdentity(
        job=job, run_key=context.get("run_id") or None, attempt=try_number,
        job_type=job_type, scheduler=config.SCHEDULER, workflow_id=workflow_id or "",
        task_id=task_id or "", map_index=-1 if map_index is None else int(map_index),
        interval_start=_iso(context.get("data_interval_start")),
        interval_end=_iso(context.get("data_interval_end")),
        upstream=tuple(sorted(getattr(task, "upstream_task_ids", None) or ())),
        inlets=_assets(getattr(task, "inlets", None)),
        outlets=_assets(getattr(task, "outlets", None)))


POLL_S = 0.2


def use_airflow_log_dir() -> None:
    """Read task logs where this Airflow writes them, unless a directory was set."""
    if config.AIRFLOW_LOG_DIR or config.AIRFLOW_LOG_SOURCE != "dir":
        return
    from airflow.configuration import conf
    config.AIRFLOW_LOG_DIR = conf.get("logging", "base_log_folder")


def failure_logged(run: core.RunIdentity) -> bool:
    """Wait until the attempt's task log shows its failure.

    The task runner logs the failure just before it asks a retry policy, but the log
    file is written by another process (the supervisor), so the line can be a moment
    behind. Waits up to REMEDIATOR_POLICY_LOG_WAIT_S.
    """
    from remediator import jobtypes
    jt = jobtypes.get(run.job_type)
    deadline = time.monotonic() + config.POLICY_LOG_WAIT_S
    while True:
        app = jt.find(run)
        if app and jt.collect(app).get("state") == "FAILED":
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(POLL_S)


def claim_retry(run: core.RunIdentity, d: core.Decision) -> str | None:
    """Claim the re-run Airflow is about to make for a failed attempt (rerun_guard.py).

    Returns:
        None when this is the one re-run of that attempt, or why it is not: another worker,
        the side judge, or an earlier evaluation of the same failure already claimed it.
        A ledger that cannot be written raises, and the caller holds the attempt.
    """
    if d.decision_id is None:
        return "the decision is not stored, so the re-run cannot be claimed"
    _, why = rerun_guard.claim(run, d.decision_id, rerun_guard.AIRFLOW_RETRY)
    return why


def tell_held(run: core.RunIdentity, d: core.Decision, why: str) -> None:
    """Tell a person that a re-run the rules decided was not made, and why (the task has no
    retries left, or it cannot apply the setting). One message per failure, whichever
    channel (notify.py). Never raises and never changes the decision."""
    try:
        from remediator import ledger, notify
        conn = ledger.connect()
        try:
            ev = notify.event_for("held", run=run, cls={"error_code": d.error_code},
                                  failure_id=d.failure_id, decision_id=d.decision_id,
                                  why=f"{d.action}: {d.reason}. Not made: {why}", action=d.action)
            notify.notify(ev, conn, log.info)
        finally:
            conn.close()
    except Exception as exc:                   # noqa: BLE001
        log.warning("could not tell anyone that the re-run was held (%s)", type(exc).__name__)


def signal_of(exception) -> str | None:
    """Return the reason the core is told when Airflow, not the job, ended the attempt:
    'timeout' for a task that ran past its execution_timeout, None for a failure."""
    return "timeout" if isinstance(exception, AirflowTaskTimeout) else None


class Remediate(RetryPolicy):
    """Runs synchronously in the worker process before the next state is decided.

    If judging itself raises (or the failure cannot be queued), the attempt is held:
    the task fails and no run is made that nobody chose. A broken remediator does not
    decide a job's fate by letting Airflow re-run it. REMEDIATOR_RERUN_UNKNOWN=allow
    restores the old fallback, Airflow's own retry settings.
    """

    def __init__(self, job: str, job_type: str = "spark", workflow_id: str | None = None,
                 task_id: str | None = None, mode: str | None = None,
                 input_rows=None) -> None:
        """
        Args:
            job: job name (a label).
            job_type: which job type handles the job.
            workflow_id, task_id: the dag_id and task_id of the task this policy is
                attached to. Give them when the policy's context may lack the task
                instance; otherwise they are read from it.
            mode: 'sync' to judge here, 'async' to queue the failure for the side
                judge and fail; default REMEDIATOR_JUDGE_MODE.
        """
        if mode not in (None, "sync", "async"):
            raise ValueError(f"mode must be 'sync' or 'async', not {mode!r}")
        self.job = job
        self.job_type = job_type
        self.workflow_id = workflow_id
        self.task_id = task_id
        self.mode = mode
        self.input_rows = input_rows

    def evaluate(self, exception, try_number, max_tries, context=None):
        """Judge the failure and decide whether Airflow should retry."""
        signal = signal_of(exception)
        log.info("judging try_number=%s max_tries=%s signal=%s", try_number, max_tries, signal)
        run = run_identity(self.job, context, try_number, self.job_type, self.workflow_id,
                           self.task_id)
        try:
            if self.job_type == "spark" and config.SPARK_COLLECTOR != "kubernetes":
                # spark-submit run inside the task: its evidence is the task log
                use_airflow_log_dir()
                if (self.mode or config.JUDGE_MODE) != "async" and not failure_logged(run):
                    raise SourceUnavailable("the failure is not in the task log yet")
            if (self.mode or config.JUDGE_MODE) == "async":
                queue_id = sidejudge.enqueue(
                    run, signal, **input_size.options(run, context, self.input_rows))
                log.info("failure queued for the side judge (queue_id=%s)", queue_id)
                return RetryDecision.fail(reason=f"queued for the side judge (queue_id="
                                                 f"{queue_id}); it decides whether to re-run")
            d = core.judge(run, log=log.info, signal=signal,
                           **input_size.options(run, context, self.input_rows))
        except Exception as exc:
            # Not judged. The attempt's job must still not be running when any retry
            # starts.
            why = self._stop(run, asked := [])
            # A cluster that could not be asked says nothing about the job. One that
            # failed by itself has ended, so Airflow's retry may start; one Airflow
            # gave up waiting for (a timeout) may still run, and is not re-run.
            if why and (asked or signal):
                return RetryDecision.fail(reason=f"not judged, and {why}")
            if not config.rerun_unknown_allowed():
                log.warning("not judged, held for a human (REMEDIATOR_RERUN_UNKNOWN=%s): "
                            "%s: %s", config.RERUN_UNKNOWN, type(exc).__name__, exc)
                return RetryDecision.fail(
                    reason=f"not judged ({type(exc).__name__}: {exc}); no re-run is made "
                           f"for a failure nobody judged (REMEDIATOR_RERUN_UNKNOWN="
                           f"{config.RERUN_UNKNOWN})")
            if isinstance(exc, SourceUnavailable):
                log.warning("not judged, the task's own retry settings apply: the "
                            "attempt's evidence could not be read (%s)", exc)
            raise
        if d.incident_id and not d.alert:
            log.info("incident %s was already reported; this failure adds no new alert",
                     d.incident_id)
        # The failure and its evidence are stored. Whatever was decided, the attempt is
        # over for Airflow, so a job that is still running or queued is stopped now.
        still_running = self._stop(run)
        # Airflow's retries enforces the cap; a policy can only stop earlier.
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        if still_running:
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {still_running}")
        try:
            refused = claim_retry(run, d)
        except Exception as exc:                # noqa: BLE001
            log.exception("could not claim the re-run of try %s", run.attempt)
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): the re-run could not "
                                             f"be claimed in the ledger ({type(exc).__name__})")
        if refused:
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {refused}")
        delay = datetime.timedelta(seconds=d.delay_s) if d.delay_s else None
        return RetryDecision.retry(delay=delay, reason=d.reason)

    @staticmethod
    def _stop(run: core.RunIdentity, asked: list | None = None) -> str | None:
        """Stop the attempt's job if it still runs. Return None when nothing is left
        running, or why it could not be stopped. `asked` gets an entry when the cluster
        was reached and the job is known to be there: an empty one after a failure
        means it is not known whether anything runs."""
        try:
            core.stop_unit(run, log=log.info)
            return None
        except SourceUnavailable as exc:
            log.warning("could not look for the job of try %s: %s", run.attempt, exc)
            return f"it is not known whether the attempt's job still runs ({exc})"
        except Exception as exc:               # noqa: BLE001
            if asked is not None:
                asked.append(True)
            log.exception("could not stop the job of try %s", run.attempt)
            return (f"the attempt's job is still running and could not be stopped "
                    f"({type(exc).__name__}: {exc})")


def before_retry(context, *, task_log=False):
    """Airflow pre_execute hook. Check again after any scheduler delay."""
    from contextlib import closing
    from airflow.sdk.exceptions import AirflowFailException
    from remediator import dispatch, ledger

    ti = context["ti"]
    if ti.try_number <= 1:
        return
    try:
        with closing(ledger.connect()) as conn:
            with conn.cursor() as cur:
                cur.execute("""SELECT c.decision_id FROM rerun_claim c
                               JOIN job_run r USING (job_run_id) JOIN job j USING (job_id)
                               WHERE j.scheduler=%s AND j.workflow_id=%s AND j.task_id=%s
                               AND r.external_run_id=%s AND r.map_index=%s AND c.try_number=%s
                               AND c.generation=0 AND c.state IN ('claimed','done')""",
                            (config.SCHEDULER, ti.dag_id, ti.task_id, ti.run_id,
                             ti.map_index, ti.try_number - 1))
                claim = cur.fetchone()
            if not claim:
                return
            row = dispatch.decision(conn, claim[0])
            use_airflow_log_dir()
            run = core.RunIdentity(**dispatch.target(row))
            if task_log and run.job_type == "spark":
                config.SPARK_COLLECTOR = ("airflow_api" if config.AIRFLOW_LOG_SOURCE == "api"
                                          else "airflow_log")
            held = dispatch.validate(conn, run, claim[0], "before_execute", None)
    except Exception as exc:
        raise AirflowFailException(f"Cannot verify retry ({type(exc).__name__})") from exc
    if held:
        raise AirflowFailException(f"Retry held: {held}")
