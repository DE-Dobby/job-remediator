"""The Airflow task job type: any Airflow task that is not a Spark job.

Its only evidence is the attempt's task log (jobtypes/tasklog.py): the exception the
task failed with and its causes, the task runner's own error when the task never ran,
the last error lines, an exit code if the log gives one, and the try number. Nothing
here knows Spark; a task that runs spark-submit belongs to the Spark job type with the
airflow_log collector.

There is no setting to move, so no rule of this job type is an `adjust`: a failure is
re-run as-is, re-run later, or left for a human.

Classification goes by what Python and Airflow themselves print, never by a job's own
wording. The first matching line wins:

    scheduler_api_unreachable   the task runner's "Could not reach the Execution API
                                server"; the task body never ran
    permission_denied           PermissionError, "[Errno 13] Permission denied"
    service_unreachable         ConnectionRefusedError, "[Errno 111] Connection refused"
    http_read_timeout           ReadTimeout / "Read timed out", or the task SDK's
                                API_SERVER_ERROR with exception_type ReadTimeout
    unknown                     anything else

Where each phrase comes from is cited next to the type in infra/sql/02-ops-seed.sql.
"""
from __future__ import annotations

import re

from remediator import config
from remediator.jobtypes import tasklog

ERROR_LINES = 5           # last error and warning events kept
LINE_MAX = 500            # each cut at this length
EXIT_RE = re.compile(r"(?:return code|exit code|exit status|returncode)[ =:]+(-?\d+)", re.I)
ERRNO_RE = re.compile(r"\[Errno (\d+)\]")
# Exception class names that may be stored as a signal: Python's own and Airflow's.
EXCEPTIONS = ("PermissionError", "ConnectionRefusedError", "ConnectionError", "TimeoutError",
              "ReadTimeout", "ConnectTimeout", "URLError", "HTTPError", "FileNotFoundError",
              "OSError", "RuntimeError", "ValueError", "KeyError", "AirflowRuntimeError",
              "AirflowException", "AirflowTaskTimeout")
ERRNOS = (2, 13, 104, 110, 111, 113)


def task_signals(records: list[dict]) -> dict:
    """Reduce a task log's records to what they say about the task's end.

    Returns:
        failed: the task runner logged a failure.
        not_started: the task runner could not reach the scheduler; the task body never ran.
        exceptions: [{class, message}] of the failure, causes first, the raised one last.
        exception, message: the raised one's class and message (the task runner's own
            error text when the task never ran).
        runner_error: the task runner's short error text, e.g. '[Errno 111] Connection
            refused', when the task never ran.
        server: the scheduler address the task runner could not reach.
        error_lines: the last error and warning events.
        exit_code: an exit code the log states, or None.
        try_number: the attempt number the log states, or None.
    """
    out = {"failed": False, "not_started": False, "exceptions": [], "exception": None,
           "message": None, "runner_error": None, "server": None, "error_lines": [],
           "exit_code": None, "try_number": None}
    for r in records:
        event = tasklog.scrub(str(r.get("event") or ""))
        if isinstance(r.get("try_number"), int):
            out["try_number"] = r["try_number"]
        if isinstance(r.get("exit_code"), int) and not isinstance(r["exit_code"], bool):
            out["exit_code"] = r["exit_code"]
        if r.get("level") in ("warning", "error", "critical"):
            out["error_lines"] = (out["error_lines"] + [event[:LINE_MAX]])[-ERROR_LINES:]
            m = EXIT_RE.search(event)
            if m:
                out["exit_code"] = int(m.group(1))
        if not tasklog.task_failed(r):
            continue
        out["failed"] = True
        detail = [d for d in (r.get("error_detail") or []) if isinstance(d, dict)]
        if event == tasklog.FAILED_EVENT and detail:
            out["exceptions"] = [{"class": d.get("exc_type"),
                                  "message": tasklog.scrub(str(d.get("exc_value") or ""))[:LINE_MAX]}
                                 for d in detail]
            out["exception"] = out["exceptions"][-1]["class"]
            out["message"] = out["exceptions"][-1]["message"]
        elif tasklog.NOT_STARTED in event:
            out["not_started"] = True
            out["runner_error"] = tasklog.scrub(str(r.get("error") or ""))[:LINE_MAX] or None
            out["server"] = tasklog.scrub(str(r.get("server") or "")) or None
            out["message"] = f"{event} ({out['runner_error'] or 'no error text'})"[:LINE_MAX]
        elif out["message"] is None:
            out["message"] = event[:LINE_MAX]
    return out


def _texts(task: dict) -> list[str]:
    """Every 'class: message' the failure carries, the raised exception first."""
    return [f"{e.get('class') or ''}: {e.get('message') or ''}"
            for e in reversed(task.get("exceptions") or [])] or [task.get("message") or ""]


def _has(texts: list[str], *needles: str) -> str | None:
    return next((t for t in texts if any(n in t for n in needles)), None)


def classify(ev: dict) -> dict:
    """Classify a task log's evidence. The first matching branch wins.

    Returns:
        error_code, failure_mode, evidence lines, error class and text.
    """
    task = ev.get("task") or {}
    texts = _texts(task)
    error_class, error_text = task.get("exception"), task.get("message")
    why = [f"{error_class or 'error'}: {(error_text or '')[:200]}"] if error_text else []
    res = ev.get("resource") or {}

    def out(code: str, mode: str | None, line: str) -> dict:
        why.append(line + (f" ({res['kind']} {res['value']})" if res else ""))
        return {"error_code": code, "failure_mode": mode, "evidence": why,
                "error_class": error_class, "error_text": error_text}

    # 1) The task never ran: nothing it would have done says anything.
    if task.get("not_started"):
        err = task.get("runner_error") or ""
        mode = ("connection_refused" if "refused" in err
                else "timed_out" if "timed out" in err.lower() else "execution_api")
        return out("scheduler_api_unreachable", mode,
                   "the task runner could not reach the scheduler's API: the task body never ran")
    # 2) The operating system refused a file. The same file refuses the next attempt.
    if _has(texts, "PermissionError", "[Errno 13]", "Permission denied"):
        return out("permission_denied", "file", "the task was refused access")
    # 3) Nothing listens at the address: the service is down or not up yet.
    if _has(texts, "ConnectionRefusedError", "[Errno 111]", "Connection refused"):
        return out("service_unreachable", "connection_refused",
                   "a connection the task opened was refused")
    # 4) The other side accepted and did not answer in time.
    hit = _has(texts, "ReadTimeout", "Read timed out", "read operation timed out")
    if hit:
        return out("http_read_timeout",
                   "scheduler_api" if "API_SERVER_ERROR" in hit else "http",
                   "a request the task sent was not answered in time")
    why.append("no signal matched any rule")
    why.extend(f"last error line: {line[:160]}" for line in (task.get("error_lines") or [])[-3:])
    return {"error_code": "unknown", "failure_mode": None, "evidence": why,
            "error_class": error_class, "error_text": error_text}


def resource_of(task: dict) -> dict | None:
    """Return the resource the failure points at (tasklog.resource), or None.

    A refused file gives its path; a refused or silent connection gives host:port, read
    from a URL or a `host=…, port=…` in the failure's messages; the scheduler's API
    gives the address the task runner tried, or just its name when the log has none.
    """
    texts = _texts(task)
    if task.get("not_started"):
        return (tasklog.resource("endpoint", tasklog.endpoint(task.get("server") or ""))
                or tasklog.resource("service", "scheduler_api"))
    if _has(texts, "PermissionError", "[Errno 13]", "Permission denied"):
        return tasklog.resource("path", next(filter(None, map(tasklog.quoted_path, texts)), None))
    if _has(texts, "API_SERVER_ERROR"):
        return tasklog.resource("service", "scheduler_api")
    return tasklog.resource("endpoint", next(filter(None, map(tasklog.endpoint, texts)), None))


def collect(app_name: str) -> dict:
    """Collect what one attempt's task log holds.

    Args:
        app_name: the log path relative to the log directory (tasklog.unit_name).

    Raises:
        JobNotFound: if there is no such log under the log directory.
    """
    records = tasklog.read(app_name)
    task = task_signals(records)
    ident = tasklog.parse_path(app_name)
    started, ended, duration = tasklog.span(records)
    return {
        "app_name": app_name,
        # One Airflow deployment's task logs: the path is unique in it and never reused.
        "unit": {"cluster": config.SCHEDULER, "namespace": ident["dag_id"] or "",
                 "uid": app_name},
        "job_name": ident["task_id"],
        "run_id": app_name,
        # A log with no failure record is not proof of success: a killed task just stops.
        "state": "FAILED" if task["failed"] else "UNKNOWN",
        "error_message": task["message"],
        "failed_at": ended if task["failed"] else None,
        "started_at": started,
        "duration_s": duration,
        "config": {"conf": {}, "env": {}},
        "task": task,
        "resource": resource_of(task) if task["failed"] else None,
    }


def signals(ev: dict) -> list[tuple[str, str, str | None, str]]:
    """Return the failure's facts under fixed keys. No message, path or host is copied."""
    task = ev.get("task") or {}
    out: dict[str, tuple] = {}

    def add(key: str, kind: str, value=None) -> None:
        out[key] = (key, kind, None if value is None else str(value), "task_log")

    if task.get("not_started"):
        add("task.not_started", "task_state")
    texts = _texts(task) + [task.get("runner_error") or ""]
    for e in task.get("exceptions") or []:
        name = (e.get("class") or "").split(".")[-1]
        if name in EXCEPTIONS:
            add(f"task.exception={name}", "exception", name)
    for t in texts:
        for n in ERRNO_RE.findall(t):
            if int(n) in ERRNOS:
                add(f"task.errno={n}", "errno", n)
    code = task.get("exit_code")
    if isinstance(code, int) and -255 <= code <= 255:
        add(f"task.exit_code={code}", "exit_code", code)
    kind = (ev.get("resource") or {}).get("kind")
    if kind in ("path", "endpoint", "service"):
        add(f"resource.kind={kind}", "resource", kind)
    return [out[k] for k in sorted(out)]


class AirflowTaskJobType:
    """JobType implementation for a plain Airflow task. See jobtypes.JobType."""

    name = "airflow_task"
    # Stored with every classification. Bump it when a branch changes what an existing
    # failure would be labelled.
    classifier_version = "1"

    def unit_name(self, run) -> str:
        return tasklog.unit_name(run)

    def find(self, run, strict: bool = False) -> str | None:
        return tasklog.find(run)

    def collect(self, app_name: str, signal: str | None = None,
                strict: bool = False) -> dict:
        """A task log reads the same whatever ended the task; `signal` is not used."""
        return collect(app_name)

    def classify(self, ev: dict) -> dict:
        return classify(ev)

    def signals(self, ev: dict, cls: dict) -> list[tuple[str, str, str | None, str]]:
        return signals(ev)

    def current_value(self, path: str, cfg: dict):
        """No setting of a task is known: nothing to step from."""
        return None

    def blocked(self, cfg: dict, path: str, value: str) -> str | None:
        return None

    def nothing_written(self, ev: dict, cls: dict) -> str | None:
        """A task whose body never ran wrote nothing; of any other, nothing is known."""
        return "the task body never ran" if (ev.get("task") or {}).get("not_started") else None

    def usage(self, ev: dict) -> tuple[float | None, float | None]:
        return ev.get("duration_s"), None

    def store_details(self, cur, failure_id: int, ev: dict) -> None:
        """A task has no detail rows of its own."""

    def failed_units(self) -> list[str]:
        return tasklog.failed_units()


JOB_TYPE = AirflowTaskJobType()
