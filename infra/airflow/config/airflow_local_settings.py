"""Airflow's cluster policy file: hands every task to the remediator's policy.

Airflow imports a module of this name from its Python path when it starts (the DAG
processor, the scheduler and every worker). infra/airflow/env.sh puts this directory
on PYTHONPATH; on another deployment copy the file to $AIRFLOW_HOME/config/ and make
the `remediator` package importable.

Loading it changes nothing by itself: the policy attaches nothing unless
REMEDIATOR_POLICY is `observe` or `act` (remediator/adapters/airflow_policy.py).
"""
from __future__ import annotations

import logging
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
if (ROOT / "remediator").is_dir() and str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

__all__ = ["task_policy"]


def task_policy(task) -> None:
    """Called by Airflow for every task of every DAG it loads."""
    # Imported here, not at the top: this file is read while Airflow's settings are
    # still being set up. A remediator that cannot be imported must not stop a DAG
    # from loading, so the task is then left as it is.
    try:
        from remediator.adapters import airflow_policy
    except Exception:                          # noqa: BLE001
        logging.getLogger(__name__).warning(
            "remediator cluster policy could not be loaded; tasks are left as they are",
            exc_info=True)
        return
    airflow_policy.task_policy(task)
