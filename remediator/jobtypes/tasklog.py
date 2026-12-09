"""Read Airflow task logs. Shared by the job types whose evidence is a task log.

The logs are read from a directory in Airflow's layout (REMEDIATOR_AIRFLOW_LOG_DIR):

    dag_id=<dag>/run_id=<run>/task_id=<task>[/map_index=<n>]/attempt=<try>.log

Each line is one JSON record (Airflow 3 structured logging). That relative path is an
attempt's unit name. Reading the log over Airflow's REST API is not built.

Paths in object storage, result rows and anything shaped like a credential are removed
from every text taken out of a log (scrub): the evidence is stored whole in the ledger.

A failure can point at a resource: the file it could not open, the host and port that
refused it. resource() normalizes that into a key, so the same trouble seen by other
tasks and other runs can be told to be the same.
"""
from __future__ import annotations

import datetime
import json
import pathlib
import re
import urllib.parse

from remediator import config
from remediator.errors import JobNotFound

# The task runner's own error when it could not report to the scheduler, so the task
# body never ran (Airflow task SDK, supervisor: "Could not reach the Execution API server")
NOT_STARTED = "Could not reach the Execution API server"
FAILED_EVENT = "Task failed with exception"

_S3 = re.compile(r"\b(?:s3[an]?|gs|abfss?|wasbs?|hdfs)://[^\s'\",\]\)}]+")
_ROWS = re.compile(r"rows=\[.*", re.S)
_SECRET = re.compile(r"(?i)\b([\w.-]*(?:password|passwd|secret|token|credential|"
                     r"access[-_.]?key|api[-_.]?key)[\w.-]*\s*[=:]\s*)[^\s\",']+")
_URL_USER = re.compile(r"://[^/\s:@]+:[^/\s@]+@")
_URL = re.compile(r"\b(https?|wss?|tcp)://([^\s/'\"()<>,;]+)")
_HOST_PORT = re.compile(r"\bhost='?([\w.-]+)'?, port=(\d+)")
_QUOTED_PATH = re.compile(r"['\"](/[^'\"]+)['\"]")
_PORTS = {"http": 80, "ws": 80, "https": 443, "wss": 443}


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
        raise RuntimeError("REMEDIATOR_AIRFLOW_LOG_DIR is not set: Airflow task logs are "
                           "read from that directory")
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


def records(text: str) -> list[dict]:
    """Parse a task log into records. A line that is not JSON becomes a bare event."""
    out = []
    for line in text.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            rec = None
        out.append(rec if isinstance(rec, dict) else {"event": line})
    return out


def read(app_name: str) -> list[dict]:
    """Return the records of one attempt's log.

    Raises:
        JobNotFound: if there is no such log under the log directory.
    """
    base = root().resolve()
    path = (base / app_name).resolve()
    if base not in path.parents or not path.is_file():
        raise JobNotFound(f"Airflow task log '{app_name}' not found under {base}")
    return records(path.read_text(encoding="utf-8", errors="replace"))


def seconds(start: str | None, end: str | None) -> float | None:
    """Return the seconds between two record timestamps, or None."""
    try:
        a = datetime.datetime.fromisoformat(start.replace("Z", "+00:00"))
        b = datetime.datetime.fromisoformat(end.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return round((b - a).total_seconds(), 1)


def span(recs: list[dict]) -> tuple[str | None, str | None, float | None]:
    """Return (first timestamp, last timestamp, seconds between) of a log's records."""
    stamps = [r["timestamp"] for r in recs if isinstance(r.get("timestamp"), str)]
    if not stamps:
        return None, None, None
    return stamps[0], stamps[-1], seconds(stamps[0], stamps[-1])


def task_failed(r: dict) -> bool:
    """True if a record is the task runner saying the attempt failed."""
    return r.get("level") in ("error", "critical") and r.get("logger") == "task"


def failed_units() -> list[str]:
    """Return the path of every attempt log under the log directory that shows a failure."""
    base = root()
    out = []
    for path in sorted(base.glob("dag_id=*/run_id=*/task_id=*/**/attempt=*.log")):
        recs = records(path.read_text(encoding="utf-8", errors="replace"))
        if any(task_failed(r) for r in recs):
            out.append(path.relative_to(base).as_posix())
    return out


def endpoint(text: str) -> str | None:
    """Return the first `host:port` a text names, from a URL or `host=…, port=…`."""
    m = _URL.search(text or "")
    if m:
        netloc = m.group(2).rsplit("@", 1)[-1]
        try:
            parsed = urllib.parse.urlsplit(f"//{netloc}")
            host, port = parsed.hostname, parsed.port
        except ValueError:
            return None
        port = port or _PORTS.get(m.group(1))
        return f"{host}:{port}" if host and port else host
    m = _HOST_PORT.search(text or "")
    return f"{m.group(1)}:{m.group(2)}" if m else None


def quoted_path(text: str) -> str | None:
    """Return the first absolute path a text names in quotes, normalized."""
    m = _QUOTED_PATH.search(text or "")
    return str(pathlib.PurePosixPath(m.group(1))) if m else None


def resource(kind: str, value: str | None) -> dict | None:
    """Build the resource a failure points at: {kind, value, key}, or None without a value.

    kind is 'path' (a file or directory), 'endpoint' (host:port) or 'service' (a named
    service whose address the log does not give).
    """
    return {"kind": kind, "value": value, "key": f"{kind}:{value}"} if value else None
