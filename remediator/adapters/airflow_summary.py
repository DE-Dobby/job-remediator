"""The daily summary as an Airflow DAG, so the scheduler that is already running sends it.
In a file of the DAGs folder (docs/daily-summary.md):

    from remediator.adapters.airflow_summary import summary_dag   # an Airflow DAG
    summary_dag("08:00", timezone="Europe/Berlin")
"""
from __future__ import annotations

import datetime

from airflow.sdk import DAG, task

DAG_ID = "remediator_summary"


def task_states(items: list[dict]) -> dict:
    """Ask Airflow, through the task's own connection to it, what state each task is in."""
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    wanted: dict[str, list[dict]] = {}
    for i in items:
        wanted.setdefault(i["dag"], []).append(i)
    out = {}
    for dag_id, of_dag in wanted.items():
        got = RuntimeTaskInstance.get_task_states(
            dag_id=dag_id, task_ids=sorted({i["task"] for i in of_dag}),
            run_ids=sorted({i["run"] for i in of_dag}))
        for i in of_dag:
            states = got.get(i["run"]) or {}
            name = i["task"] if i["map_index"] < 0 else f"{i['task']}_{i['map_index']}"
            if name in states:
                out[i["job_run_id"]] = str(states[name] or "none")
    return out


def summary_dag(at: str = "08:00", *, timezone: str = "UTC", dag_id: str = DAG_ID) -> DAG:
    """A DAG with one task that sends the summary once a day at `at` (HH:MM in `timezone`).

    A channel that does not take it fails the task, which tries again; whatever is not
    delivered today is part of tomorrow's message."""
    import pendulum
    hour, minute = (int(x) for x in at.split(":"))
    with DAG(dag_id, schedule=f"{minute} {hour} * * *",
             start_date=pendulum.datetime(2026, 1, 1, tz=timezone), catchup=False,
             max_active_runs=1, tags=["remediator:off"],
             description="Daily summary of failures and recoveries") as dag:

        @task(retries=5, retry_delay=datetime.timedelta(minutes=10))
        def send_summary():
            from remediator import summary
            got = summary.send(task_states)
            print(got)
            failed = {c: r for c, r in got.items() if r.startswith("failed")}
            if failed:
                raise RuntimeError(f"summary not delivered: {failed}")

        send_summary()
    return dag
