"""Collect failure signals for Spark run by `spark-submit` inside an Airflow task.

There is no SparkApplication, no pod and no History Server here: the driver runs in
the Airflow worker, in client mode, and the only record of an attempt is its Airflow
task log. One source:

    Airflow task log   the task's own exception, each spark-submit's exit code, and the
                       driver output the task copied in, one `spark| ` line each

The log is read from a directory in Airflow's layout (REMEDIATOR_AIRFLOW_LOG_DIR):

    dag_id=<dag>/run_id=<run>/task_id=<task>[/map_index=<n>]/attempt=<try>.log

Each line is one JSON record (Airflow 3 structured logging). That relative path is the
unit's name. Reading the log over Airflow's REST API is not built.

What this evidence cannot hold, and so leaves empty: executor and driver pod signals,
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

import datetime
import json
import pathlib
import re

from remediator import config
from remediator.errors import JobNotFound
from remediator.jobtypes.spark import collector

SPARK_PREFIX = "spark| "
# The task logs one line per spark-submit when it ends: "spark-submit <name>: rc=<n> <s>s"
SUBMIT_RE = re.compile(r"^spark-submit (\S+): rc=(-?\d+|None) (\d+)s$")
# The task runner's own error when it could not report to the scheduler, so the task
# body never ran (Airflow task SDK, supervisor: "Could not reach the Execution API server")
NOT_STARTED = "Could not reach the Execution API server"
FAILED_EVENT = "Task failed with exception"

_S3 = re.compile(r"\b(?:s3[an]?|gs|abfss?|wasbs?|hdfs)://[^\s'\",\]\)}]+")
_ROWS = re.compile(r"rows=\[.*", re.S)
_SECRET = re.compile(r"(?i)\b([\w.-]*(?:password|passwd|secret|token|credential|"
                     r"access[-_.]?key|api[-_.]?key)[\w.-]*\s*[=:]\s*)[^\s\",']+")
_URL_USER = re.compile(r"://[^/\s:@]+:[^/\s@]+@")


def scrub(text: str) -> str:
    """Remove what must not be stored: storage paths, result rows, credentials."""
    text = _S3.sub("s3://<path>", text)
    text = _ROWS.sub("rows=[<removed>]", text)
    text = _SECRET.sub(lambda m: f"{m.group(1)}<removed>", text)
    return _URL_USER.sub("://<removed>@", text)


def root() -> pathlib.Path:
    """Return the configured log directory.

    Raises:
        RuntimeError: if REMEDIATOR_AIRFLOW_LOG_DIR is not set.
    """
    if not config.AIRFLOW_LOG_DIR:
        raise RuntimeError("REMEDIATOR_AIRFLOW_LOG_DIR is not set: the airflow_log collector "
                           "reads task logs from that directory")
    return pathlib.Path(config.AIRFLOW_LOG_DIR)


def unit_name(run) -> str:
    """Return the log path of one attempt, relative to the log directory."""
    mapped = f"map_index={run.map_index}/" if run.map_index >= 0 else ""
    return (f"dag_id={run.workflow_id}/run_id={run.run_key}/"
            f"task_id={run.task_id or run.job}/{mapped}attempt={run.attempt}.log")


def find(run) -> str | None:
    """Return the attempt's log path if the log exists, else None."""
    name = unit_name(run)
    return name if (root() / name).is_file() else None


def parse_path(name: str) -> dict:
    """Split a log path into dag_id, run_id, task_id, map_index and attempt."""
    parts = dict(p.split("=", 1) for p in pathlib.PurePosixPath(name).parts if "=" in p)
    try:
        attempt = int(parts.get("attempt", "").removesuffix(".log"))
    except ValueError:
        attempt = None
    return {"dag_id": parts.get("dag_id"), "run_id": parts.get("run_id"),
            "task_id": parts.get("task_id"), "map_index": int(parts.get("map_index", -1)),
            "attempt": attempt}


def _records(text: str) -> list[dict]:
    """Parse a task log into records. A line that is not JSON becomes a bare event."""
    out = []
    for line in text.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            rec = None
        out.append(rec if isinstance(rec, dict) else {"event": line})
    return out


def _seconds(start: str | None, end: str | None) -> float | None:
    try:
        a = datetime.datetime.fromisoformat(start.replace("Z", "+00:00"))
        b = datetime.datetime.fromisoformat(end.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return round((b - a).total_seconds(), 1)


def task_signals(records: list[dict]) -> dict:
    """Reduce a task log's records to what the task itself says about its end.

    Returns:
        failed: the task runner logged a failure.
        exception: the class of the exception the task failed with, or None.
        message: its message, scrubbed.
        not_started: the task runner could not reach the scheduler; the task body never ran.
        submits: [{name, rc, seconds}] for every spark-submit the task finished.
        rc: the first non-zero spark-submit exit code, or None.
        spark_lines: how many driver output lines the task copied in.
        cut_lines: how many of them reach the 1000 characters they are cut at.
    """
    exc = message = None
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
        if r.get("level") not in ("error", "critical") or r.get("logger") != "task":
            continue
        failed = True
        detail = r.get("error_detail") or []
        if event == FAILED_EVENT and detail:
            # The last entry is the exception that was raised; earlier ones are its causes.
            exc = detail[-1].get("exc_type")
            message = scrub(str(detail[-1].get("exc_value") or ""))[:500]
        elif NOT_STARTED in event:
            not_started = True
            message = scrub(f"{event} ({r.get('error') or 'no error text'})")[:500]
        elif message is None:
            message = scrub(event)[:500]
    return {"failed": failed, "exception": exc, "message": message,
            "not_started": not_started, "submits": submits,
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
    base = root().resolve()
    path = (base / app_name).resolve()
    if base not in path.parents or not path.is_file():
        raise JobNotFound(f"Airflow task log '{app_name}' not found under {base}")
    records = _records(path.read_text(encoding="utf-8", errors="replace"))
    task = task_signals(records)
    ident = parse_path(app_name)
    stamps = [r["timestamp"] for r in records if isinstance(r.get("timestamp"), str)]
    started, ended = (stamps[0], stamps[-1]) if stamps else (None, None)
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
        "duration_s": _seconds(started, ended),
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
    }


def failed_units() -> list[str]:
    """Return the path of every attempt log under the log directory that shows a failure."""
    base = root()
    out = []
    for path in sorted(base.glob("dag_id=*/run_id=*/task_id=*/**/attempt=*.log")):
        records = _records(path.read_text(encoding="utf-8", errors="replace"))
        if task_signals(records)["failed"]:
            out.append(path.relative_to(base).as_posix())
    return out
