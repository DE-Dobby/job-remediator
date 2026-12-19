"""Collect failure signals for Spark run by `spark-submit` inside an Airflow task.

There is no SparkApplication, no pod and no History Server here: the driver runs in
the Airflow worker, in client mode, and the only record of an attempt is its Airflow
task log. One source:

    Airflow task log   the task's own exception, each spark-submit's exit code, and the
                       driver output the task copied in, one `spark| ` line each

A task that calls spark-submit without the wrapper has none of those lines. Its settings are
then reconstructed from where they were written down (spark_conf.py: the command line the
task logged, spark-defaults.conf, a Standalone master's web UI, an event log), and the driver
output is the task's own output records, whatever level Spark logged at.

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

import json
import re

from remediator import config, spark_conf
from remediator.jobtypes import tasklog
from remediator.jobtypes.spark import collector
from remediator.jobtypes.tasklog import (FAILED_EVENT, NOT_STARTED, failed_units,  # noqa: F401
                                         find, parse_path, root, scrub, unit_name)

SPARK_PREFIX = "spark| "
# The task logs one line per spark-submit when it ends: "spark-submit <name>: rc=<n> <s>s"
SUBMIT_RE = re.compile(r"^spark-submit (\S+): rc=(-?\d+|None) (\d+)s$")
# The lines the wrapper (remediator/spark_submit.py) adds: the settings the attempt ran
# with, and what the History Server said about it
EXTRA_RE = re.compile(r"^spark-submit (\S+): (conf|history|writes) (\{.*\})$")
SECRET_KEY = re.compile(r"(?i)password|passwd|secret|token|credential|access[-_.]?key|"
                        r"api[-_.]?key|private[-_.]?key")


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
        extras: what the spark-submit wrapper logged: conf, history, writes (dicts).
    """
    exc = message = server = None
    failed = not_started = False
    submits, spark, cut = [], 0, 0
    extras: dict = {}
    for r in records:
        event = str(r.get("event") or "")
        if event.startswith(SPARK_PREFIX):
            spark += 1
            cut += len(event) - len(SPARK_PREFIX) >= 1000
            continue
        x = EXTRA_RE.match(event)
        if x:
            try:
                extras[x.group(2)] = json.loads(x.group(3))     # the last attempt's wins
            except ValueError:
                pass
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
            "spark_lines": spark, "cut_lines": cut, "extras": extras}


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
    return evidence(tasklog.read(app_name), app_name)


def evidence(records: list[dict], app_name: str, offline: bool = False) -> dict:
    """Build the evidence of one attempt from its log records (what collect returns).

    Args:
        offline: read nothing but the records: no Standalone master, event log, History
            Server, properties file or spark-defaults.conf (`remediator diagnose`).
    """
    task = task_signals(records)
    ident = parse_path(app_name)
    started, ended, duration = tasklog.span(records)
    driver_out = "\n".join(scrub(str(r["event"])[len(SPARK_PREFIX):]) for r in records
                           if str(r.get("event") or "").startswith(SPARK_PREFIX))
    extras = task.pop("extras")
    wrapped = isinstance(extras.get("conf"), dict)
    if not driver_out:
        # No wrapper (or it was killed before it copied the driver's lines in): the driver's
        # output is what the task printed, the live echo included
        driver_out = "\n".join(scrub(str(r["event"])) for r in records if tasklog.is_output(r))
    found = None if wrapped else spark_conf.discover(records, offline=offline)
    hist = extras.get("history") if isinstance(extras.get("history"), dict) else {}
    ev = {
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
        # Only a task that ran its spark-submit through the wrapper logs what it ran with
        "config": found["config"] if found else config_of(extras.get("conf")),
        "executors": [],
        "driver": None,
        "oom_killed": [],
        "jvm_oom_exit": [],
        "log": collector.parse_log(driver_out),
        "history": {"failed_stages": hist.get("failed_stages") or [],
                    "executor_peaks": hist.get("executor_peaks") or [],
                    "sql_ops": hist.get("sql_ops") or [],
                    "sql_writes": hist.get("sql_writes") or [],
                    "sql_has_python": bool(hist.get("sql_has_python"))},
        "task": task,
        # Only a task that never ran points at something: the scheduler it could not reach.
        "resource": (tasklog.resource("endpoint", tasklog.endpoint(task["server"] or ""))
                     or tasklog.resource("service", "scheduler_api")) if task["not_started"]
        else None,
    }
    if found:
        ev["config_sources"] = found["sources"]
        ev["standalone"] = {"app": found["app"], "workers": found["workers"]}
    # What a plain task's classifier reads: a task that ran Spark and then failed on an SSH or
    # HTTP call, or a database, is told by that (SparkJobType.classify falls back to it)
    from remediator.jobtypes import airflow_task
    ev["plain"] = airflow_task.task_signals(records)
    ev["progress"] = spark_conf.progress(records, None if offline else found,
                                         ended if task["failed"] else None)
    if isinstance(extras.get("writes"), dict):
        ev["writes"] = extras["writes"]
    return ev


def config_of(logged) -> dict:
    """Return the configuration the attempt ran with: what the wrapper logged (redacted
    again here, the log being only as safe as its writer), or nothing known."""
    cfg = {"app_type": "Python", "conf": {}, "env": {}}
    if not isinstance(logged, dict):
        return cfg
    cfg.update({k: v for k, v in logged.items() if k not in ("conf", "env")})
    cfg["conf"] = {str(k): "<removed>" if SECRET_KEY.search(str(k)) else scrub(str(v))
                   for k, v in (logged.get("conf") or {}).items()}
    return cfg


# Only YARN and Kubernetes have a memory overhead; a driver that runs in this process
# (client mode) has none of its own
NO_OVERHEAD = {"local": "local mode has no containers", "standalone": "standalone has no "
               "containers"}


def blocked(cfg: dict, path: str, value: str) -> str | None:
    """Say why a setting cannot take effect where this task runs spark-submit, or None.

    Applying it would re-run the job unchanged and spend an attempt.
    """
    kind = cfg.get("master_kind")
    biggest = cfg.get("max_worker_memory_mb")
    if kind == "standalone" and biggest and path == "executor.memory":
        from remediator.jobtypes.spark import capacity
        if capacity._spark_mib(value) > biggest:
            return (f"{path}={value} exceeds the largest Standalone worker's memory "
                    f"({biggest}MiB): the application would wait for resources forever")
    if not kind or not path.endswith(".memoryOverhead"):
        return None
    if kind in NO_OVERHEAD:
        return f"{path} has no effect: {NO_OVERHEAD[kind]}, so there is no overhead to raise"
    if path.startswith("driver.") and cfg.get("deploy_mode") == "client":
        return f"{path} has no effect: the driver runs in the task (client mode)"
    return None
