"""Which tasks the Airflow cluster policy covers, and in which mode. No Airflow import, so
`remediator doctor` can ask it on a machine that only has the CLI. The policy itself, and
the rules of this module, are described in adapters/airflow_policy.py.
"""
from __future__ import annotations

import fnmatch

from remediator import config

OBSERVE, ACT = "observe", "act"
TAG = "remediator"
# The DAG author's word that running a task again is harmless: all of the DAG's tasks, or
# with `:task_id` one of them
SAFE_TAG = f"{TAG}:rerun-safe"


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
    if (TAG in tags or any(t.startswith(SAFE_TAG) for t in tags)
            or _matches(include, dag_id, task_id)):
        return mode
    return None


def marked_safe(task_id: str, tags=()) -> bool:
    """True if the DAG's tags mark this task safe to re-run."""
    tags = {str(t).strip().lower() for t in tags or ()}
    return SAFE_TAG in tags or f"{SAFE_TAG}:{str(task_id).strip().lower()}" in tags


def managed_retry(dag_id: str, task_id: str, tags=(), *, patterns=None) -> bool:
    """True if the remediator makes this task's re-runs itself when the task has no
    retries left: the DAG is tagged `remediator:retry`, or a pattern of
    REMEDIATOR_MANAGED_RETRY names it. A tag `remediator:off` wins."""
    patterns = config.MANAGED_RETRY if patterns is None else patterns
    tags = {str(t).strip().lower() for t in tags or ()}
    if f"{TAG}:off" in tags:
        return False
    return f"{TAG}:retry" in tags or _matches(patterns, dag_id, task_id)
