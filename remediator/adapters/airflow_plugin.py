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
