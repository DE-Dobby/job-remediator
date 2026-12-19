"""Two sample DAGs for the quickstart (docs/quickstart.md). Nothing here imports the
remediator: they are DAGs as anyone would write them. The cluster policy covers them because
they are tagged `remediator`.

Both fail on their first try the way a task does when a service it calls is down: a
connection to a port nobody listens on is refused (ConnectionRefusedError, "[Errno 111]
Connection refused"). The service "comes back" on the next try, so the failure is safe to
play with. What differs is what the task did before it failed.

    quickstart_flaky_report       rewrites a report file. Running it twice leaves one report.
                                  Declared re-run safe, so the remediator re-runs it.
    quickstart_charge_customer    appends a line to a charges log, then fails. Running it
                                  twice charges twice. Declared NOT re-run safe, so the
                                  remediator must not re-run it and hands it to a person.

Airflow's own `retries` stay on both. In observe mode they decide, as they always did; in act
mode the remediator decides whether a retry happens.
"""
from __future__ import annotations

import pathlib
import socket

import pendulum
from airflow.sdk import DAG, get_current_context, task

OUT = pathlib.Path("/opt/airflow/out")
STATE = pathlib.Path("/opt/airflow/qs-state")


def _service_is_down_on_the_first_try(name: str) -> None:
    """Refuse the connection on the first try of a DAG run, accept it afterwards."""
    ctx = get_current_context()
    STATE.mkdir(parents=True, exist_ok=True)
    seen = STATE / f"{name}-{ctx['run_id'].replace(':', '_')}"
    if seen.exists():
        return
    seen.touch()
    socket.create_connection(("127.0.0.1", 9), timeout=3).close()      # nothing listens here


@task(retries=2, retry_delay=pendulum.duration(seconds=5))
def build_report() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    _service_is_down_on_the_first_try("report")
    (OUT / "report.csv").write_text("day,orders\n2026-01-01,42\n")     # rewritten whole


@task(retries=2, retry_delay=pendulum.duration(seconds=5))
def charge() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "charges.log", "a") as f:                          # appended: not repeatable
        f.write("charged customer 7 for order 1001\n")
    _service_is_down_on_the_first_try("charge")                        # the confirmation call fails


for dag_id, body in (("quickstart_flaky_report", build_report),
                     ("quickstart_charge_customer", charge)):
    with DAG(dag_id=dag_id, schedule=None, catchup=False, max_active_runs=1,
             tags=["remediator", "quickstart"],
             start_date=pendulum.datetime(2026, 1, 1, tz="UTC")):
        body()
