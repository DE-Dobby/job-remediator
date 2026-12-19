"""Task logs of Spark Standalone called from a BashOperator, as Airflow 3.4 writes them.

The driver runs in the Airflow container (client mode), so its output is the task's output:
one JSON record per line with the operator's logger. Spark logs at WARN unless the job asks
for more, so the WARN and ERROR lines below are what a task has by default and the INFO lines
(`granted`, `finished`) are there only when the job turned INFO on. Hosts, apps and paths are
made up; the line formats are Spark 4.1's.
"""
from __future__ import annotations

import datetime
import json

BASH = "airflow.providers.standard.operators.bash.BashOperator"
RUN = "scheduled__2026-03-02T00:00:00+00:00"
T0 = datetime.datetime(2026, 3, 2, 1, 0, 0, tzinfo=datetime.timezone.utc)
COMMAND = ("spark-submit --master spark://spark-master:7077 --deploy-mode client \\\n"
           "  --name orders_etl --executor-memory 1g --driver-memory 1g \\\n"
           "  --conf spark.sql.shuffle.partitions=200 /opt/jobs/orders_etl.py --date 2026-03-01")

OOM_EXECUTOR = [
    "WARN TaskSetManager: Lost task 3.0 in stage 2.0 (TID 41) (172.18.0.5 executor 0): "
    "ExecutorLostFailure (executor 0 exited caused by one of the running tasks) Reason: "
    "Command exited with code 52",
    "ERROR TaskSchedulerImpl: Lost executor 0 on 172.18.0.5: Command exited with code 52",
    "ERROR TaskSetManager: Task 3 in stage 2.0 failed 4 times; aborting job",
    "org.apache.spark.SparkException: Job aborted due to stage failure: Task 3 in stage 2.0 "
    "failed 4 times, most recent failure: Lost task 3.3 in stage 2.0 (TID 44) (172.18.0.5 "
    "executor 3): ExecutorLostFailure (executor 3 exited caused by one of the running tasks) "
    "Reason: Command exited with code 52",
]
NO_RESOURCES = ("WARN TaskSchedulerImpl: Initial job has not accepted any resources; check your "
                "cluster UI to ensure that workers are registered and have sufficient resources")
DRIVER_BROADCAST = [
    "ERROR TaskSetManager: Task failed",
    "org.apache.spark.sql.errors.SparkOutOfMemoryError: Not enough memory to build and broadcast "
    "the table to all worker nodes. As a workaround, you can either disable broadcast by setting "
    "spark.sql.autoBroadcastJoinThreshold to -1 or increase the spark driver memory by setting "
    "spark.driver.memory to a higher value.",
]


def ts(seconds: float) -> str:
    return (T0 + datetime.timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")


def log(output: list, *, command: str | None = COMMAND, duration: float | None = None,
        exception=("airflow.sdk.exceptions.AirflowException",
                   "Bash command failed. The command returned a non-zero exit code 1."),
        dag: str = "orders", ) -> str:
    """The task log of a BashOperator that ran `command`. `output`: lines (1 s apart) or
    [seconds, text] pairs, what spark-submit printed."""
    ident = {"try_number": 1, "map_index": -1, "dag_id": dag, "run_id": RUN}
    recs = [{"timestamp": ts(0), "level": "info", "event": "::group::Pre Execute", "logger": "task", **ident}]
    if command:
        recs.append({"timestamp": ts(1), "level": "info", "logger": BASH, **ident,
                     "event": "Running command: " + repr(["/usr/bin/bash", "-c", command])})
    t = 2.0
    for item in output:
        at, text = item if isinstance(item, list) else (t + 1, item)
        recs.append({"timestamp": ts(at), "level": "info", "logger": "task.stderr", **ident,
                     "event": f"26/03/02 01:00:{int(at) % 60:02d} {text}" if text.startswith(
                         ("WARN", "ERROR", "INFO")) else text})
        t = at
    end = duration or t + 1
    recs.append({"timestamp": ts(end), "level": "error", "logger": "task", **ident,
                 "event": "Task failed with exception",
                 "error_detail": [{"exc_type": exception[0], "exc_value": exception[1],
                                   "exc_notes": [], "syntax_error": None, "is_cause": False,
                                   "frames": []}]})
    return "\n".join(json.dumps(r) for r in recs) + "\n"
