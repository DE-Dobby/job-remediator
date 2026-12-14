"""Job types: everything that depends on what kind of job failed.

The core knows how to judge an attempt, keep overrides and stop retrying. It does not
know what a SparkApplication, an executor or a History Server is. A job type supplies
that: where the failed job's record is, how to read its evidence, how to classify it,
and how to read a setting out of its configuration.

Two job types today: Spark, which reads its evidence from Kubernetes or from an
Airflow task log (jobtypes/spark), and a plain Airflow task, read from its task log
(jobtypes/airflow_task). To add one (a plain Kubernetes pod, a
SQL engine), implement JobType and register it; its error codes and levers go into
error_types and remediation_rules like Spark's.
"""
from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from remediator.core import RunIdentity


class JobType(Protocol):
    """What the core needs from a job type.

    collect() returns the evidence dict. The core reads these keys from it and stores
    the whole dict as `raw`, so a failure can be re-classified later:
        app_name    unique name of the failed unit (one per attempt)
        run_id      id of the attempt; may equal app_name
        job_name    stable job name, or None if it cannot be told
        state       'FAILED' when the attempt failed
        failed_at   end time, or None
        config      the configuration it ran with; must hold `conf` and `env` dicts
        unit        {cluster, namespace, uid} of the failed unit, if the collector has it
        resource    optional: {kind, value, key} of the file or address the failure
                    points at; failures with one error_code and one key are grouped
        signal      optional: why the scheduler ended the attempt, when the job did not
                    fail by itself ('timeout')
    """

    name: str
    classifier_version: str

    def unit_name(self, run: RunIdentity) -> str:
        """Return the name (or name prefix) to submit this attempt under."""

    def find(self, run: RunIdentity, strict: bool = False) -> str | None:
        """Return the app_name of the unit this attempt submitted, or None.

        `strict` is how a judgment asks: raise errors.SourceUnavailable when the place
        the unit would be in could not be asked, instead of answering None."""

    def collect(self, app_name: str, signal: str | None = None,
                strict: bool = False) -> dict:
        """Collect the evidence for one unit. Raises JobNotFound if it does not exist,
        and with `strict` errors.SourceUnavailable when it could not be read: evidence
        nobody could look at must not be collected as evidence that is not there.

        `signal` is given only when the scheduler ended the attempt itself ('timeout':
        its deadline passed). The unit may then still be running: collect what it is
        doing, and return it as a failed attempt (state 'FAILED') that carries `signal`.
        A job type that cannot tell the difference may ignore it."""

    def stop(self, app_name: str) -> bool:
        """Optional. Stop the unit if it is still running and return True; return False
        if it has ended or is gone. Raise if it could not be stopped. Called after the
        unit's evidence is stored: stopping may delete what collect() reads."""

    def classify(self, ev: dict) -> dict:
        """Return error_code, failure_mode, evidence, error_class and error_text."""

    def signals(self, ev: dict, cls: dict) -> list[tuple[str, str, str | None, str]]:
        """Return the failure's facts as (key, kind, value, source), every key from the job
        type's fixed vocabulary. No free text: these are what may leave for a model."""

    def ranges(self, ev: dict, cls: dict) -> dict:
        """Optional. Return the numbers behind the classification as {name: range name},
        every name and range from the job type's own code. Sent to a model like signals."""

    def current_value(self, path: str, cfg: dict):
        """Return the value a rule's target_path has in a config snapshot, or None."""

    def default_value(self, path: str, cfg: dict):
        """Optional. Return the value in effect for a target_path the job did not set
        (the platform's default), or None if unknown. A job type may leave it out."""

    def blocked(self, cfg: dict, path: str, value: str) -> str | None:
        """Return why this value must not be applied (it cannot run), or None."""

    def nothing_written(self, ev: dict, cls: dict) -> str | None:
        """Optional. Return why this attempt cannot have written anything (it never
        started), or None if it may have. Asked before re-running a job whose outputs
        are not declared re-run safe. A job type that leaves it out never says so."""

    def written(self, ev: dict, cls: dict) -> dict:
        """Optional, instead of nothing_written(). Return {verdict, code, why}: verdict
        'none' (the attempt wrote nothing), 'some' (it did) or 'maybe' (it may have:
        also when the evidence is missing); a short code for the ledger and the
        sentence behind it."""

    def commit_facts(self, ev: dict) -> dict:
        """Optional. Return what else identifies this attempt to an output's commit
        check (commit_check.py), e.g. {'app_id': ...}."""

    def usage(self, ev: dict) -> tuple[float | None, float | None]:
        """Return (duration_s, core_hours) of the attempt."""

    def store_details(self, cur, failure_id: int, ev: dict) -> None:
        """Write the job type's own detail rows for a stored failure."""

    def failed_units(self) -> list[str]:
        """Return the app_name of every unit currently in a failed state."""

    def units(self) -> list[dict]:
        """Optional. Describe every unit attempts left behind where it ran, for
        core.cleanup: {name, cluster, namespace, uid, state, ended (it will not run
        again), ended_at (ISO time, or None)}. Raise if they cannot be listed."""

    def delete_unit(self, unit: dict, dry_run: bool = False) -> dict:
        """Optional, with units(). Delete one of them and whatever belongs to it, after
        checking once more that it has ended. Return {deleted, pods, why}: whether it
        was (or, with dry_run, would be) deleted, what else went with it, and why not."""


# name -> "module:attribute" of a JobType instance, imported on first use
_REGISTRY: dict[str, str] = {
    "spark": "remediator.jobtypes.spark:JOB_TYPE",
    "airflow_task": "remediator.jobtypes.airflow_task:JOB_TYPE",
}
_loaded: dict[str, JobType] = {}


def register(name: str, target: str) -> None:
    """Register a job type as 'module:attribute' naming a JobType instance."""
    _REGISTRY[name] = target
    _loaded.pop(name, None)


def get(name: str) -> JobType:
    """Return the job type registered under name."""
    if name not in _loaded:
        if name not in _REGISTRY:
            raise KeyError(f"unknown job type '{name}'. Known: {', '.join(_REGISTRY)}")
        module, _, attr = _REGISTRY[name].partition(":")
        _loaded[name] = getattr(importlib.import_module(module), attr)
    return _loaded[name]
