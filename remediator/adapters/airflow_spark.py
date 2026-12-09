"""Submitting a Spark job from Airflow with the remediator's overrides merged in.

This is the only place that knows both Airflow and Spark. The overrides have to be
read at submit time, so the manifest is rendered inside execute() rather than through
Jinja.

Three operator defaults must be set by the DAG: delete_on_termination=False (the
collector still needs the failed CR), reattach_on_restart=False (reattaching to a live
driver would ignore the judged setting) and random_name_suffix=True (a per-attempt
name keeps each attempt's evidence).
"""
from __future__ import annotations

from typing import Callable

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

from remediator import core, jobtypes
from remediator.adapters.airflow import run_identity


class RemediatedSparkJob(SparkKubernetesOperator):
    """Merge the overrides just before submitting, with a per-attempt CR name.

    Args:
        job: job name.
        render: (job, name, settings) -> SparkApplication manifest as YAML text.
            `settings` is {target_path: value}; how a path maps onto the manifest is
            the renderer's business.
    """

    def __init__(self, job: str, render: Callable[[str, str, dict], str], **kwargs) -> None:
        self.job = job
        self.render = render
        super().__init__(application_file="placeholder", **kwargs)

    def execute(self, context):
        """Pick up unjudged attempts, merge the overrides, then submit."""
        run = run_identity(self.job, context, workflow_id=self.dag_id, task_id=self.task_id)
        try:
            settings = core.overrides_for(run, log=self.log.info)
        except Exception:
            # The job must still run when the remediator cannot be reached.
            self.log.exception("could not read overrides; submitting without them")
            settings = {}

        self.name = jobtypes.get(run.job_type).unit_name(run)
        self.application_file = self.render(self.job, self.name, settings)
        self.log.info("submitting %s", self.name)

        try:
            result = super().execute(context)
        except BaseException:
            # On failure the RetryPolicy fills in the outcome while collecting
            self._record(run, settings, succeeded=False)
            raise
        self._record(run, settings, succeeded=True)
        return result

    def _record(self, run: core.RunIdentity, settings: dict, succeeded: bool) -> None:
        """Bookkeeping must not change the job's outcome, so its errors are only logged."""
        try:
            core.record_attempt(run, settings, succeeded, log=self.log.info)
        except Exception:
            self.log.exception("could not record the attempt")
