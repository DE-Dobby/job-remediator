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

The delay only postpones the next attempt; it does not add attempts. Every retry kind
spends one of the task's `retries`.
"""
from __future__ import annotations

import datetime
import logging

from airflow.sdk import RetryDecision, RetryPolicy

from remediator import core

log = logging.getLogger(__name__)


def run_identity(job: str, context, try_number: int | None = None,
                 job_type: str = "spark") -> core.RunIdentity:
    """Build the RunIdentity of the task instance in an Airflow context.

    Args:
        job: job name.
        context: Airflow task context; may be None inside a RetryPolicy.
        try_number: attempt number if the caller already has it, else read from the ti.
        job_type: which job type handles the job.
    """
    context = context or {}
    if try_number is None:
        try_number = context["ti"].try_number
    return core.RunIdentity(job=job, run_key=context.get("run_id") or "unknown",
                            attempt=try_number, job_type=job_type, scheduler="airflow")


class Remediate(RetryPolicy):
    """Runs synchronously in the worker process before the next state is decided.

    If judging itself raises, Airflow logs it and falls back to the task's normal
    retry behaviour, so a broken remediator never decides a job's fate.
    """

    def __init__(self, job: str, job_type: str = "spark") -> None:
        self.job = job
        self.job_type = job_type

    def evaluate(self, exception, try_number, max_tries, context=None):
        """Judge the failure and decide whether Airflow should retry."""
        log.info("judging try_number=%s max_tries=%s", try_number, max_tries)
        d = core.judge(run_identity(self.job, context, try_number, self.job_type),
                       log=log.info)
        # Airflow's retries enforces the cap; a policy can only stop earlier.
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        delay = datetime.timedelta(seconds=d.delay_s) if d.delay_s else None
        return RetryDecision.retry(delay=delay, reason=d.reason)
