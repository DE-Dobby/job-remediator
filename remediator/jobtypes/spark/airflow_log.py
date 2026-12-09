"""Collect failure signals for Spark run by `spark-submit` inside an Airflow task.

There is no SparkApplication, no pod and no History Server here: the driver runs in
the Airflow worker, in client mode, and the only record of an attempt is its Airflow
task log. One source:

    Airflow task log   the task's own exception, each spark-submit's exit code, and the
                       driver output the task copied in, one `spark| ` line each

The log is read as jobtypes/tasklog.py describes. What this evidence cannot hold,
and so leaves empty: executor and driver pod signals,
stage shapes, the SQL plan, and the Spark configuration (the submit command is not
logged). The memory branches of the classifier that weigh those cannot fire; a failure
is classified by the task's exception, the exit code and the exceptions in the driver
output. The driver output itself is thin: the task that copied it dropped INFO lines
and cut every line at 1000 characters.

Paths in object storage and result rows are removed before anything is kept: the
evidence is stored whole in the ledger.

CLI: REMEDIATOR_SPARK_COLLECTOR=airflow_log python -m remediator.cli collect <path>
"""
from __future__ import annotations

import re

from remediator import config
from remediator.jobtypes import tasklog
from remediator.jobtypes.spark import collector
from remediator.jobtypes.tasklog import (FAILED_EVENT, NOT_STARTED, failed_units,  # noqa: F401
                                         find, parse_path, root, scrub, unit_name)

SPARK_PREFIX = "spark| "
# The task logs one line per spark-submit when it ends: "spark-submit <name>: rc=<n> <s>s"
SUBMIT_RE = re.compile(r"^spark-submit (\S+): rc=(-?\d+|None) (\d+)s$")


def task_signals(records: list[dict]) -> dict:
    """Reduce a task log's records to what the task itself says about its end.

    Returns:
        failed: the task runner logged a failure.
        exception: the class of the exception the task failed with, or None.
        message: its message, scrubbed.
        not_started: the task runner could not reach the scheduler; the task body never ran.
        server: the scheduler address it could not reach.
        submits: [{name, rc, seconds}] for every spark-submit the task finished.
        rc: the first non-zero spark-submit exit code, or None.
        spark_lines: how many driver output lines the task copied in.
        cut_lines: how many of them reach the 1000 characters they are cut at.
    """
    exc = message = server = None
    failed = not_started = False
    submits, spark, cut = [], 0, 0
    for r in records:
        event = str(r.get("event") or "")
        if event.startswith(SPARK_PREFIX):
            spark += 1
            cut += len(event) - len(SPARK_PREFIX) >= 1000
            continue
        m = SUBMIT_RE.match(event)
        if m:
            submits.append({"name": m.group(1),
                            "rc": None if m.group(2) == "None" else int(m.group(2)),
                            "seconds": int(m.group(3))})
            continue
        if not tasklog.task_failed(r):
            continue
        failed = True
        detail = r.get("error_detail") or []
        if event == FAILED_EVENT and detail:
            # The last entry is the exception that was raised; earlier ones are its causes.
            exc = detail[-1].get("exc_type")
            message = scrub(str(detail[-1].get("exc_value") or ""))[:500]
        elif NOT_STARTED in event:
            not_started = True
            server = scrub(str(r.get("server") or "")) or None
            message = scrub(f"{event} ({r.get('error') or 'no error text'})")[:500]
        elif message is None:
            message = scrub(event)[:500]
    return {"failed": failed, "exception": exc, "message": message,
            "not_started": not_started, "server": server, "submits": submits,
            "rc": next((s["rc"] for s in submits if s["rc"] not in (0, None)), None),
            "spark_lines": spark, "cut_lines": cut}


def collect(app_name: str) -> dict:
    """Collect every signal one Airflow task log holds for one attempt.

    Args:
        app_name: the log path relative to the log directory (see unit_name).

    Returns:
        The same keys as the Kubernetes collector, with pod and History Server signals
        empty, plus `task` (task_signals).

    Raises:
        JobNotFound: if there is no such log under the log directory.
    """
    records = tasklog.read(app_name)
    task = task_signals(records)
    ident = parse_path(app_name)
    started, ended, duration = tasklog.span(records)
    driver_out = "\n".join(scrub(str(r["event"])[len(SPARK_PREFIX):]) for r in records
                           if str(r.get("event") or "").startswith(SPARK_PREFIX))
    return {
        "app_name": app_name,
        # One Airflow deployment's task logs: the path is unique in it and never reused.
        "unit": {"cluster": config.SCHEDULER, "namespace": ident["dag_id"] or "",
                 "uid": app_name},
        "job_name": ident["task_id"],
        "run_id": app_name,
        "spark_app_id": "",
        # A log with no failure record is not proof of success: a killed task just stops.
        "state": "FAILED" if task["failed"] else "UNKNOWN",
        "error_message": task["message"],
        "failed_at": ended if task["failed"] else None,
        "started_at": started,
        "duration_s": duration,
        # The submit command is not in the log, so no setting is known.
        "config": {"app_type": "Python", "conf": {}, "env": {}},
        "executors": [],
        "driver": None,
        "oom_killed": [],
        "jvm_oom_exit": [],
        "log": collector.parse_log(driver_out),
        "history": {"failed_stages": [], "executor_peaks": [], "sql_ops": [],
                    "sql_has_python": False},
        "task": task,
        # Only a task that never ran points at something: the scheduler it could not reach.
        "resource": (tasklog.resource("endpoint", tasklog.endpoint(task["server"] or ""))
                     or tasklog.resource("service", "scheduler_api")) if task["not_started"]
        else None,
    }

