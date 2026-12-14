"""Submitting a Spark job from Airflow with the remediator's overrides merged in.

This is the only place that knows both Airflow and Spark. The overrides have to be
read at submit time, so the manifest is rendered inside execute() rather than through
Jinja.

Three operator defaults must be set by the DAG: delete_on_termination=False (the
collector still needs the failed CR), reattach_on_restart=False (reattaching to a live
driver would ignore the judged setting) and random_name_suffix=True (a per-attempt
name keeps each attempt's evidence). The attempt's labels (job, run, attempt) are added
to the rendered manifest here, whatever the renderer wrote.

A hang is noticed by the task's `execution_timeout`, set per job in the DAG. When it
passes, Airflow raises AirflowTaskTimeout in execute() and calls on_kill(), which in
the provider deletes the SparkApplication at once, before the RetryPolicy runs. The
policy would then find nothing to judge. So on a timeout on_kill() leaves the job
alone: the policy reads it while it still runs, stores the evidence, and stops it
(adapters/airflow.py). Any other kill deletes the job as the provider does.
"""
from __future__ import annotations

from typing import Callable

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk.exceptions import AirflowTaskTimeout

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
        self._timed_out = False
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

        jt = jobtypes.get(run.job_type)
        self.name = jt.unit_name(run)
        manifest = self.render(self.job, self.name, settings)
        # The attempt is found again by these labels, not by its name
        label = getattr(jt, "label_manifest", None)
        self.application_file = label(manifest, run) if label else manifest
        self.log.info("submitting %s", self.name)

        self._timed_out = False
        try:
            result = super().execute(context)
        except BaseException as exc:
            # Read by on_kill(), which Airflow calls next when this is a timeout
            self._timed_out = isinstance(exc, AirflowTaskTimeout)
            # On failure the RetryPolicy fills in the outcome while collecting
            self._record(run, settings, succeeded=False)
            raise
        self._record(run, settings, succeeded=True)
        return result

    def on_kill(self) -> None:
        """Delete the job when the task is killed, except when its deadline passed.

        After a timeout the job is the only evidence of why it hung, and the retry
        policy has not seen it yet. It is left running here and stopped by the policy
        once the failure is stored. If the policy never runs (the worker dies first),
        the job stays; see docs/hangs.md, Limits.
        """
        if self._timed_out:
            self.log.info("execution_timeout passed: leaving %s for the retry policy to "
                          "judge and stop", self.name)
            return
        super().on_kill()

    def _record(self, run: core.RunIdentity, settings: dict, succeeded: bool) -> None:
        """Bookkeeping must not change the job's outcome, so its errors are only logged."""
        try:
            core.record_attempt(run, settings, succeeded, log=self.log.info)
        except Exception:
            self.log.exception("could not record the attempt")
