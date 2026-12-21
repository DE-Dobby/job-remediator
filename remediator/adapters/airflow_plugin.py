"""The cluster policy as an Airflow plugin, so an installed package needs no settings file.

Airflow loads every entry point of the group `airflow.policy` (pyproject.toml). This module
is imported while Airflow's settings are still being set up, so it imports nothing of the
remediator at the top. A task that already has a retry_policy is never touched, so it is
harmless next to an airflow_local_settings.py that calls the same policy.
"""
from __future__ import annotations

import logging

from airflow.policies import hookimpl


@hookimpl
def task_policy(task) -> None:
    """Called by Airflow for every task of every DAG it loads."""
    try:
        from remediator.adapters import airflow_policy
    except Exception:                          # noqa: BLE001 - a DAG must still load
        logging.getLogger(__name__).warning(
            "remediator cluster policy could not be loaded; tasks are left as they are",
            exc_info=True)
        return
    airflow_policy.task_policy(task)


@hookimpl(hookwrapper=True)
def get_airflow_context_vars(context):
    """Add the map index to what a task's command sees (AIRFLOW_CTX_MAP_INDEX, -1 when not
    mapped): Airflow exports the DAG, run, task and try, and the mapped instances of a task
    must not share `remediator spark-submit` ledger rows or `remediator dbt` state. And how
    often the try was rescheduled (AIRFLOW_CTX_RESCHEDULE_COUNT): a late run keeps its try
    number, and `remediator dbt` has to know it is not the first one.

    A wrapper, so that the variables of an airflow_local_settings.py or another plugin
    with this hook (Airflow keeps only one answer) are added to, not replaced."""
    outcome = yield
    if outcome.excinfo is not None:
        return
    ti = context.get("task_instance")
    if ti is None:
        return
    index = getattr(ti, "map_index", None)
    outcome.force_result({"map_index": str(-1 if index is None else index),
                          "reschedule_count": str(context.get("task_reschedule_count") or 0),
                          **(outcome.get_result() or {})})
