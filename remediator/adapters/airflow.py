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
    airflow_decides RetryDecision.default()          nothing to add and no evidence
                                                     against a re-run: the task's own
                                                     retry settings (not under
                                                     REMEDIATOR_STRICT=on)

A failure that cannot be judged (no run id, the ledger down, anything raised) is left
to the task's own retry settings, with one warning saying why.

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
import hashlib
import logging
import math
import time

from airflow.sdk import RetryDecision, RetryPolicy
from airflow.sdk.definitions._internal.abstractoperator import MAX_RETRY_DELAY
from airflow.sdk.exceptions import AirflowTaskTimeout

from remediator import config, core, dispatch, input_size, rerun_guard, sidejudge
from remediator.errors import SourceUnavailable
from remediator.policy_scope import marked_safe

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
    tags = getattr(context.get("dag") or getattr(task, "dag", None), "tags", None)
    return core.RunIdentity(
        tagged_safe=None if tags is None else marked_safe(task_id, tags),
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


def worker_facts(context) -> dict | None:
    """What Airflow told this worker about the task instance it is running, in the shape
    the REST API answers in. None when the context has no task instance: the API is asked
    instead."""
    ti = (context or {}).get("ti")
    try:
        map_index = -1 if ti.map_index is None else int(ti.map_index)
        return {"dag_id": ti.dag_id, "dag_run_id": context["run_id"], "task_id": ti.task_id,
                "map_index": map_index, "try_number": int(ti.try_number), "state": "running"}
    except (AttributeError, KeyError, TypeError, ValueError):
        return None


def left_to_airflow(why: str, d: core.Decision | None = None, context=None,
                    retries_left: bool = False):
    """The answer when the remediator takes no action and has no reason to stop one: the
    task's own retry settings, said once in the task log with what would change it."""
    fix = (" To let the remediator act on it: if running this task again is harmless, tag "
           "its DAG `remediator:rerun-safe` (docs/rerun-safety.md)."
           if "not declared re-run safe" in why else
           "" if "no setting or retry" in why else
           " `remediator doctor` checks the setup.")
    log.warning("remediator: taking no action; the task's own retry settings apply. What it "
                "found: %s.%s", why, fix)
    delay = retry_delay(d, context) if d and retries_left else None
    if delay:
        # Only with a retry left: this changes when it starts, never how many there are
        log.warning("remediator: the task is marked safe to re-run, so its retry waits %ss "
                    "(the rule's wait, longer than the task's own delay)",
                    int(delay.total_seconds()))
        return RetryDecision.retry(delay=delay, reason=why)
    return RetryDecision.default()


def take_back(d: core.Decision) -> None:
    """Remove the setting an adjust decision added, when its re-run is left to Airflow."""
    if not d.applied or d.decision_id is None:
        return
    try:
        from remediator import ledger
        conn = ledger.connect()
        try:
            ledger.drop_override(conn, d.decision_id)
        finally:
            conn.close()
    except Exception as exc:                   # noqa: BLE001
        log.warning("could not remove the setting of decision %s (%s)", d.decision_id,
                    type(exc).__name__)


def not_claimed(d: core.Decision, why: str, context=None):
    """The answer when the re-run could not be claimed: stop when the reason is evidence
    against running again, else leave it to the task's own retry settings."""
    if config.STRICT or d.decision_id is None or dispatch.risky(why):
        return RetryDecision.fail(reason=f"not re-run ({d.reason}): {why}")
    take_back(d)
    # claim_retry is only reached with a retry left
    return left_to_airflow(f"{d.reason}, but {why}", d, context, True)


def own_delay(context) -> datetime.timedelta | None:
    """The delay Airflow itself would wait before this task's next attempt: retry_delay,
    or with retry_exponential_backoff the value of TaskInstance._compute_retry_deadline
    (3.3, 3.4; the test compares the two). None when the context does not say."""
    context = context or {}
    ti = context.get("ti")
    task = context.get("task") or getattr(ti, "task", None)
    delay = getattr(task, "retry_delay", None)
    if not isinstance(delay, datetime.timedelta):
        return None
    multiplier = getattr(task, "retry_exponential_backoff", 0) or 1.0
    if multiplier == 1.0 or multiplier <= 0:
        return delay
    limit = MAX_RETRY_DELAY
    try:
        low = max(1, math.ceil(delay.total_seconds() * multiplier ** (ti.try_number - 1)))
    except OverflowError:
        low = limit
    logical = getattr(context.get("dag_run"), "logical_date", context.get("logical_date"))
    seed = f"{ti.dag_id}#{ti.task_id}#{logical}#{ti.try_number}"
    spread = int(hashlib.sha1(seed.encode(), usedforsecurity=False).hexdigest(), 16)
    out = datetime.timedelta(seconds=min(low + spread % low, limit))
    most = getattr(task, "max_retry_delay", None)
    return min(most, out) if most else out


def retry_delay(d: core.Decision, context) -> datetime.timedelta | None:
    """The delay to give a retry, or None for the task's own.

    A task marked safe to re-run (Decision.wait_s) waits the longer of its own delay and
    the rule's; every other task keeps exactly its own. REMEDIATOR_STRICT=on: the rule's."""
    if config.STRICT:
        return datetime.timedelta(seconds=d.delay_s) if d.delay_s else None
    if not d.wait_s:
        return None
    rule = datetime.timedelta(seconds=d.wait_s)
    try:
        own = own_delay(context)
    except Exception as exc:                   # noqa: BLE001
        log.warning("could not work out the task's own retry delay (%s)", type(exc).__name__)
        return rule
    return None if own is not None and own >= rule else rule


def claim_retry(run: core.RunIdentity, d: core.Decision, context=None) -> str | None:
    """Claim the re-run Airflow is about to make for a failed attempt (rerun_guard.py).

    Returns:
        None when this is the one re-run of that attempt, or why it is not: another worker,
        the side judge, or an earlier evaluation of the same failure already claimed it.
        A ledger that cannot be written raises, and the caller holds the attempt.
    """
    if d.decision_id is None:
        return "the decision is not stored, so the re-run cannot be claimed"
    _, why = rerun_guard.claim(run, d.decision_id, rerun_guard.AIRFLOW_RETRY,
                               ti_facts=worker_facts(context))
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
            retries_left = max_tries is not None and try_number <= max_tries
            d = core.judge(run, log=log.info, signal=signal, retries_left=retries_left,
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
            if not config.STRICT:
                return left_to_airflow(f"it could not judge this failure: "
                                       f"{type(exc).__name__}: {exc}")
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
        if still_running and (d.retry or d.airflow_decides):
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {still_running}")
        if d.airflow_decides:
            return left_to_airflow(d.reason, d, context, retries_left)
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        try:
            refused = claim_retry(run, d, context)
        except Exception as exc:                # noqa: BLE001
            log.exception("could not claim the re-run of try %s", run.attempt)
            why = f"the re-run could not be claimed in the ledger ({type(exc).__name__})"
            if not config.STRICT:
                return left_to_airflow(f"{d.reason}, but {why}", d, context, retries_left)
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {why}")
        if refused:
            return not_claimed(d, refused, context)
        return RetryDecision.retry(delay=retry_delay(d, context), reason=d.reason)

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
    """Airflow pre_execute hook. Check again after any scheduler delay.

    Only a re-run the remediator claimed is checked. It is stopped on evidence against
    running again (dispatch.risky), and always for a verified attempt. When the check
    itself cannot be made, the setting the remediator added is taken back and the task
    runs as Airflow would run it. REMEDIATOR_STRICT=on stops it instead."""
    from contextlib import closing
    from airflow.sdk.exceptions import AirflowFailException
    from remediator import ledger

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
            held = dispatch.validate(conn, run, claim[0], "before_execute", None,
                                     worker_facts(context))
            if held and not (config.STRICT or dispatch.risky(held) or row.get("verification")):
                log.warning("remediator: cannot vouch for this retry (%s); it runs as Airflow "
                            "would run it, without a changed setting", held)
                ledger.drop_override(conn, claim[0])
                held = None
    except Exception as exc:
        if config.STRICT:
            raise AirflowFailException(f"Cannot verify retry ({type(exc).__name__})") from exc
        log.warning("remediator: could not check this retry (%s: %s); it runs as Airflow "
                    "would run it. `remediator doctor` checks the setup.",
                    type(exc).__name__, exc)
        return
    if held:
        raise AirflowFailException(f"Retry held: {held}")
