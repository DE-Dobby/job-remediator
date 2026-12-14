"""Plain tasks that fail in ways the rules know, for the cluster policy.

Nothing here imports or names the remediator: these are DAGs as someone else would
write them. Whether a task is judged is decided outside, by the cluster policy
(remediator/adapters/airflow_policy.py, REMEDIATOR_POLICY):

    plain_refused     no tag; covered only if REMEDIATOR_POLICY_INCLUDE names it.
                      Connects to a port nobody listens on (service_unreachable)
    plain_denied      tagged `remediator`. Opens a file it may not read
                      (permission_denied)
    plain_opted_out   tagged `remediator:off`: the same failure, never covered
"""

from __future__ import annotations

import os
import socket
import tempfile

import pendulum
from airflow.sdk import DAG, task


@task(retries=2, retry_delay=pendulum.duration(seconds=15))
def refused() -> None:
    """Port 9 (discard) on this host: closed unless someone runs a discard service."""
    socket.create_connection(("127.0.0.1", 9), timeout=5).close()


@task(retries=2, retry_delay=pendulum.duration(seconds=15))
def denied() -> None:
    """A file with no permission bits. Run as root this opens and the task succeeds."""
    path = os.path.join(tempfile.gettempdir(), "plain_denied.txt")
    if not os.path.exists(path):
        with open(path, "w") as f:
            f.write("x")
        os.chmod(path, 0)
    with open(path) as f:
        f.read()


def build(dag_id: str, body, tags: list[str]) -> DAG:
    with DAG(dag_id=dag_id, schedule=None, catchup=False, max_active_runs=1, tags=tags,
             start_date=pendulum.datetime(2026, 11, 1, tz="UTC")) as dag:
        body()
    return dag


dag_refused = build("plain_refused", refused, ["plain"])
dag_denied = build("plain_denied", denied, ["plain", "remediator"])
dag_opted_out = build("plain_opted_out", denied, ["plain", "remediator:off"])
