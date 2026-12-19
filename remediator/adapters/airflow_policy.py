"""Airflow cluster policy: attach the remediator to tasks without editing their DAGs.

Airflow calls a cluster policy's `task_policy(task)` for every task of every DAG it
loads, in the DAG processor and again in the worker that runs the task (both go
through DagBag.bag_dag; read in airflow/dag_processing/dagbag.py and
airflow/sdk/execution_time/task_runner.py, 3.3.2). The policy here gives a covered task
a `retry_policy`, the same hook the DAGs in dags/ set by hand:

    task_policy(task)    the cluster policy; infra/airflow/config/airflow_local_settings.py
                         hands every task to it
    covers(...)          which tasks, and in which mode
    RemediateTask        the RetryPolicy a covered task gets

Which tasks (covers):

    REMEDIATOR_POLICY               off (default) | observe | act, for the deployment
    DAG tag `remediator`            the DAG's tasks are covered, in the deployment's mode
    DAG tag `remediator:observe`    covered, and only observed even where the
                                    deployment acts
    DAG tag `remediator:off`        not covered, whatever the settings say
    REMEDIATOR_POLICY_INCLUDE       patterns of dag_id or dag_id.task_id covered
                                    without a tag; `*` is every task
    REMEDIATOR_POLICY_EXCLUDE       the same patterns, not covered; wins over a tag
                                    and an inclusion

A task that already has a retry_policy is never touched, so the DAGs that attach the
remediator themselves (RemediatedSparkJob with Remediate) run as before.

What a covered task gets. It is judged as job type `airflow_task`: from its own task
log, whatever the operator is. Nothing else about the task is changed.

    observe   the failure and the decision the rules would have made are stored
              (decision.mode 'observe'); Airflow's own retry settings decide
    act       the decision is followed: `escalate` fails the task without its remaining
              retries, `retry_after` replaces the task's retry_delay for that retry.
              A failure no rule knows (`unknown`) keeps the task's own retry settings

Whenever the failure cannot be judged (no run id, no failure in the task log within
REMEDIATOR_POLICY_LOG_WAIT_S, the ledger does not answer, anything raised), the answer
is RetryDecision.default(): the task's own retry settings. A policy can end a task's
retries early; it cannot add any.
"""
from __future__ import annotations

import datetime
import fnmatch
import logging
import re

from airflow.sdk import RetryDecision, RetryPolicy

from remediator import config, core, jobtypes
from remediator.adapters.airflow import (claim_retry, failure_logged, run_identity, signal_of,
                                         use_airflow_log_dir)

log = logging.getLogger(__name__)

OBSERVE, ACT = "observe", "act"
TAG = "remediator"
JOB_TYPE = "airflow_task"
UNKNOWN = "unknown"
POLL_S = 0.2


def _matches(patterns, dag_id: str, task_id: str) -> bool:
    return any(fnmatch.fnmatchcase(dag_id, p) or fnmatch.fnmatchcase(f"{dag_id}.{task_id}", p)
               for p in patterns)


def covers(dag_id: str, task_id: str, tags=(), *, mode: str | None = None,
           include=None, exclude=None) -> str | None:
    """Return the mode a task is covered in ('observe' or 'act'), or None to leave it.

    The deployment's mode is the most a task gets: a tag can keep a DAG at observe or
    take it out, never make it act where the deployment only observes.

    Args:
        tags: the DAG's tags.
        mode, include, exclude: the settings; read from config when left out.
    """
    mode = config.POLICY if mode is None else mode
    include = config.POLICY_INCLUDE if include is None else include
    exclude = config.POLICY_EXCLUDE if exclude is None else exclude
    tags = {str(t).strip().lower() for t in tags or ()}
    if mode not in (OBSERVE, ACT):
        return None
    if f"{TAG}:off" in tags or _matches(exclude, dag_id, task_id):
        return None
    if f"{TAG}:{OBSERVE}" in tags:
        return OBSERVE
    if TAG in tags or _matches(include, dag_id, task_id):
        return mode
    return None


def task_policy(task) -> None:
    """Give a covered task its retry policy. Never raises: an exception here would stop
    Airflow from loading the DAG."""
    try:
        if getattr(task, "retry_policy", None) is not None:
            return
        dag = task.get_dag() if hasattr(task, "get_dag") else getattr(task, "dag", None)
        mode = covers(task.dag_id, task.task_id, getattr(dag, "tags", None) or ())
        if mode:
            task.retry_policy = RemediateTask(mode, task.dag_id, task.task_id)
    except Exception:                          # noqa: BLE001
        log.warning("remediator cluster policy: task %s left as it is",
                    getattr(task, "task_id", "?"), exc_info=True)


def _use_airflow_log_dir() -> None:
    use_airflow_log_dir()


# What remediator/spark_submit.py writes at the end of a run: the job is the name in it
SPARK_SUBMIT = re.compile(r"^spark-submit (\S+): (?:rc=|conf )")


def _spark_job(run: core.RunIdentity) -> str | None:
    """Return the job name if the attempt ran spark-submit through the wrapper
    (`remediator spark-submit`), else None."""
    try:
        from remediator.jobtypes import tasklog
        for r in tasklog.read(tasklog.unit_name(run)):
            m = SPARK_SUBMIT.match(str(r.get("event") or ""))
            if m:
                return m.group(1)
    except Exception:                          # noqa: BLE001 - then it is a plain task
        pass
    return None


class RemediateTask(RetryPolicy):
    """The retry policy of a task the cluster policy covers. Runs in the worker, after
    the task runner logged the failure and before the task's next state is decided."""

    def __init__(self, mode: str, workflow_id: str, task_id: str) -> None:
        """
        Args:
            mode: 'observe' or 'act'.
            workflow_id, task_id: the dag_id and task_id of the task it is attached to.
        """
        self.mode = mode
        self.workflow_id = workflow_id
        self.task_id = task_id

    def evaluate(self, exception, try_number, max_tries, context=None):
        """Judge the failure. Anything that goes wrong holds the attempt: the task fails
        and no run is made that nobody chose. With REMEDIATOR_RERUN_UNKNOWN=allow it is
        left to Airflow's own retry settings instead, and so is a task that is only
        observed: observing never changes what Airflow does."""
        try:
            return self._evaluate(exception, try_number, context)
        except Exception as exc:               # noqa: BLE001
            if self.mode == ACT and not config.rerun_unknown_allowed():
                log.exception("remediator: not judged; held for a human "
                              "(REMEDIATOR_RERUN_UNKNOWN=%s)", config.RERUN_UNKNOWN)
                return RetryDecision.fail(
                    reason=f"not judged ({type(exc).__name__}: {exc}); no re-run is made "
                           f"for a failure nobody judged (REMEDIATOR_RERUN_UNKNOWN="
                           f"{config.RERUN_UNKNOWN})")
            log.exception("remediator: not judged; the task's own retry settings apply")
            return RetryDecision.default()

    def _evaluate(self, exception, try_number, context):
        run = run_identity(self.task_id, context, try_number, JOB_TYPE, self.workflow_id,
                           self.task_id)
        if not run.identified:
            log.info("remediator: no run id; the task's own retry settings apply")
            return RetryDecision.default()
        _use_airflow_log_dir()
        if not failure_logged(run):
            log.info("remediator: the failure is not in the task log after %ss; not "
                     "judged, the task's own retry settings apply", config.POLICY_LOG_WAIT_S)
            return RetryDecision.default()
        job = _spark_job(run)
        if job:
            # The task ran spark-submit through the wrapper: judge it as a Spark job
            # from the same log, with the settings the wrapper logged
            config.SPARK_COLLECTOR = ("airflow_api" if config.AIRFLOW_LOG_SOURCE == "api"
                                      else "airflow_log")
            run = run_identity(job, context, try_number, "spark", self.workflow_id,
                               self.task_id)
        if self.mode != ACT:
            d = core.judge(run, log=log.info, jev_client=None, record_only=True,
                           signal=signal_of(exception))
            log.info("remediator observed %s: the rules would %s (%s); the task's own "
                     "retry settings apply", d.error_code, d.action, d.reason)
            return RetryDecision.default()
        d = core.judge(run, log=log.info, signal=signal_of(exception))
        if d.error_code in (None, UNKNOWN):
            log.info("remediator: no rule knows this failure (%s); the task's own retry "
                     "settings apply", d.reason)
            return RetryDecision.default()
        if d.incident_id and not d.alert:
            log.info("incident %s was already reported; this failure adds no new alert",
                     d.incident_id)
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        refused = claim_retry(run, d)         # one re-run per failed attempt, whoever asks
        if refused:
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {refused}")
        delay = datetime.timedelta(seconds=d.delay_s) if d.delay_s else None
        return RetryDecision.retry(delay=delay, reason=d.reason)
