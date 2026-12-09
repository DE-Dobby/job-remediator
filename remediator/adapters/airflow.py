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

The delay only postpones the next attempt; it does not add attempts. Every retry kind
spends one of the task's `retries`.
"""
from __future__ import annotations

import datetime
import logging

from airflow.sdk import RetryDecision, RetryPolicy

from remediator import config, core

log = logging.getLogger(__name__)


def _iso(value) -> str | None:
    return value.isoformat() if hasattr(value, "isoformat") else None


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
    return core.RunIdentity(
        job=job, run_key=context.get("run_id") or None, attempt=try_number,
        job_type=job_type, scheduler=config.SCHEDULER, workflow_id=workflow_id or "",
        task_id=task_id or "", map_index=-1 if map_index is None else int(map_index),
        interval_start=_iso(context.get("data_interval_start")),
        interval_end=_iso(context.get("data_interval_end")))


class Remediate(RetryPolicy):
    """Runs synchronously in the worker process before the next state is decided.

    If judging itself raises, Airflow logs it and falls back to the task's normal
    retry behaviour, so a broken remediator never decides a job's fate.
    """

    def __init__(self, job: str, job_type: str = "spark", workflow_id: str | None = None,
                 task_id: str | None = None) -> None:
        """
        Args:
            job: job name (a label).
            job_type: which job type handles the job.
            workflow_id, task_id: the dag_id and task_id of the task this policy is
                attached to. Give them when the policy's context may lack the task
                instance; otherwise they are read from it.
        """
        self.job = job
        self.job_type = job_type
        self.workflow_id = workflow_id
        self.task_id = task_id

    def evaluate(self, exception, try_number, max_tries, context=None):
        """Judge the failure and decide whether Airflow should retry."""
        log.info("judging try_number=%s max_tries=%s", try_number, max_tries)
        d = core.judge(run_identity(self.job, context, try_number, self.job_type,
                                    self.workflow_id, self.task_id), log=log.info)
        if d.incident_id and not d.alert:
            log.info("incident %s was already reported; this failure adds no new alert",
                     d.incident_id)
        # Airflow's retries enforces the cap; a policy can only stop earlier.
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        delay = datetime.timedelta(seconds=d.delay_s) if d.delay_s else None
        return RetryDecision.retry(delay=delay, reason=d.reason)
