"""Read Airflow task logs over Airflow 3's REST API, for when the log directory cannot
be mounted where the judgment runs. tasklog.py uses this when
REMEDIATOR_AIRFLOW_LOG_SOURCE is 'api'.

Only these requests are made, all of them GET:

    /api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}/logs/{try}    one attempt's log
    /api/v2/dags/{dag}/dagRuns/~/taskInstances?state=failed&...         failed task instances
    /api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}/tries         their attempts
    /api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}[/{map}]       one task instance:
                                         its state and try number, before a re-run

and one POST through the side judge (including approved retries), to re-run a task it decided to
re-run; that needs an account that may edit the DAG:

    /api/v2/dags/{dag}/clearTaskInstances                                clear_task()

The log is asked for as JSON: `content` is a list of the same records the log file
holds one per line, and `continuation_token` is set while there is more to read (a task
still running); it is followed until it is empty.

Credentials come from the process environment only, never from .env:

    REMEDIATOR_AIRFLOW_API_TOKEN                a bearer token (JWT), used as it is
    REMEDIATOR_AIRFLOW_API_USER / _PASSWORD     exchanged once for a token with
                                                POST /auth/token (Airflow 3 does not
                                                take basic auth on /api/v2); the only
                                                request here that is not a GET

An account that can only read is enough.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request

from remediator import config
from remediator.errors import JobNotFound

FAILED_STATES = ("failed", "up_for_retry")
PAGE = 100                # task instances per list request
_token: dict = {}         # the exchanged token, kept for the life of the process
_logs: dict = {}          # unit name -> records; a judgment reads one log several times
_LOGS_MAX = 256


class AirflowApiError(RuntimeError):
    """The API could not be read: unreachable, timed out, refused, or not JSON."""


def base() -> str:
    """Return the configured API base URL, e.g. http://airflow:8080.

    Raises:
        RuntimeError: if REMEDIATOR_AIRFLOW_API_URL is not set.
    """
    if not config.AIRFLOW_API_URL:
        raise RuntimeError("REMEDIATOR_AIRFLOW_API_URL is not set: with "
                           "REMEDIATOR_AIRFLOW_LOG_SOURCE=api task logs are read from it")
    return config.AIRFLOW_API_URL.rstrip("/")


def _open(req: urllib.request.Request) -> dict:
    """Send a request and return its JSON body.

    Raises:
        urllib.error.HTTPError: on an HTTP error status, for the caller to read.
        AirflowApiError: unreachable, timed out, or the answer is not a JSON object.
    """
    try:
        with urllib.request.urlopen(req, timeout=config.AIRFLOW_API_TIMEOUT_S) as r:
            data = json.load(r)
    except urllib.error.HTTPError:
        raise
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise AirflowApiError(f"Airflow API not reachable at {base()}: "
                              f"{getattr(exc, 'reason', exc)}") from None
    except ValueError:
        raise AirflowApiError(f"Airflow API at {base()} did not answer with JSON") from None
    if not isinstance(data, dict):
        raise AirflowApiError(f"Airflow API at {base()} answered with JSON that is not an object")
    return data


def token() -> str:
    """Return the bearer token: the one given, or one exchanged for the user and password.

    Raises:
        AirflowApiError: if no credentials are set or the exchange is refused.
    """
    given = os.environ.get("REMEDIATOR_AIRFLOW_API_TOKEN")
    if given:
        return given
    user = os.environ.get("REMEDIATOR_AIRFLOW_API_USER")
    password = os.environ.get("REMEDIATOR_AIRFLOW_API_PASSWORD")
    if not user or password is None:
        raise AirflowApiError("no Airflow API credentials: export REMEDIATOR_AIRFLOW_API_TOKEN, "
                              "or REMEDIATOR_AIRFLOW_API_USER and REMEDIATOR_AIRFLOW_API_PASSWORD")
    key = (base(), user)
    if key not in _token:
        req = urllib.request.Request(
            f"{base()}/auth/token", method="POST",
            data=json.dumps({"username": user, "password": password}).encode(),
            headers={"Content-Type": "application/json", "Accept": "application/json"})
        try:
            got = _open(req).get("access_token")
        except urllib.error.HTTPError as exc:
            raise AirflowApiError(f"Airflow API refused the user and password "
                                  f"(HTTP {exc.code} from /auth/token)") from None
        if not got:
            raise AirflowApiError("Airflow API /auth/token answered without an access_token")
        _token.clear()
        _token[key] = got
    return _token[key]


def get(path: str, params: list[tuple[str, str]] | None = None) -> dict | None:
    """GET an API path and return its JSON body, or None on 404.

    Args:
        path: below the base URL, each segment already quoted.
        params: query parameters; a key may repeat.

    Raises:
        AirflowApiError: unreachable, timed out, refused (401/403) or another HTTP error.
    """
    url = f"{base()}{path}" + (f"?{urllib.parse.urlencode(params)}" if params else "")
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "Authorization": f"Bearer {token()}"})
    try:
        return _open(req)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        if exc.code in (401, 403):
            _token.clear()
            raise AirflowApiError(f"Airflow API refused the credentials "
                                  f"(HTTP {exc.code} on {path})") from None
        raise AirflowApiError(f"Airflow API answered HTTP {exc.code} on {path}") from None


def post(path: str, body: dict) -> dict:
    """POST a JSON body to an API path and return the JSON answer.

    Raises:
        AirflowApiError: unreachable, timed out, refused, or any HTTP error (404 too).
    """
    req = urllib.request.Request(
        f"{base()}{path}", method="POST", data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json",
                 "Authorization": f"Bearer {token()}"})
    try:
        return _open(req)
    except urllib.error.HTTPError as exc:
        if exc.code in (401, 403):
            _token.clear()
        detail = exc.read()[:300].decode(errors="replace") if exc.fp else ""
        raise AirflowApiError(f"Airflow API answered HTTP {exc.code} on {path}"
                              + (f": {detail}" if detail else "")) from None


def task_instance(dag_id: str, run_id: str, task_id: str, map_index: int = -1) -> dict | None:
    """Return one task instance as Airflow reports it (state, try_number), or None when it
    does not exist. Used to check that the attempt a re-run was decided for is still the
    one that failed (rerun_guard.moved)."""
    mapped = f"/{int(map_index)}" if map_index is not None and map_index >= 0 else ""
    return get(f"/api/v2/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances/{_q(task_id)}"
               f"{mapped}")


def clear_task(dag_id: str, run_id: str, task_id: str, map_index: int = -1) -> list[dict]:
    """Clear one failed task instance so the scheduler runs it again, with the next try
    number. Its downstream tasks are left alone and the DAG run is set running
    again, as `Clear` in the UI does. Only a task instance that is failed is cleared.

    Returns:
        the task instances that were cleared ([] when it was not failed any more).
    """
    task = [task_id, map_index] if map_index >= 0 else task_id
    got = post(f"/api/v2/dags/{_q(dag_id)}/clearTaskInstances", {
        "dry_run": False, "dag_run_id": run_id, "task_ids": [task], "only_failed": True,
        "include_downstream": False, "include_upstream": False, "include_future": False,
        "include_past": False, "reset_dag_runs": True})
    return got.get("task_instances") or []


def _q(segment: str) -> str:
    return urllib.parse.quote(str(segment), safe="")


def _ti_path(ident: dict) -> str:
    return (f"/api/v2/dags/{_q(ident['dag_id'])}/dagRuns/{_q(ident['run_id'])}"
            f"/taskInstances/{_q(ident['task_id'])}")


def invalidate_log(name: str) -> None:
    """Never reuse judgment-time evidence during dispatch."""
    _logs.pop(name, None)


def log_records(name: str, ident: dict) -> list[dict]:
    """Return the records of one attempt's log.

    Args:
        name: the attempt's unit name (tasklog.unit_name), for the error text and the cache.
        ident: tasklog.parse_path(name).

    Raises:
        JobNotFound: if Airflow has no such task instance or attempt (404).
        AirflowApiError: if the API could not be read.
    """
    if name in _logs:
        return _logs[name]
    if not (ident.get("dag_id") and ident.get("run_id") and ident.get("task_id")
            and ident.get("attempt")):
        raise JobNotFound(f"'{name}' does not name an Airflow task attempt")
    path = f"{_ti_path(ident)}/logs/{int(ident['attempt'])}"
    params = [("full_content", "true"), ("map_index", str(ident.get("map_index", -1)))]
    records: list[dict] = []
    seen, more = set(), None
    for _ in range(config.AIRFLOW_API_MAX_PAGES):
        page = get(path, params + ([("token", more)] if more else []))
        if page is None:
            raise JobNotFound(f"Airflow has no log for '{name}'")
        content = page.get("content")
        if isinstance(content, str):       # an older server, or a plain-text answer
            content = [{"event": line} for line in content.splitlines()]
        records += [r if isinstance(r, dict) else {"event": str(r)} for r in content or []]
        more = page.get("continuation_token")
        # No token: the log is complete. The same token again, or an empty page: nothing
        # new will come from asking once more.
        if not more or more in seen or not content:
            break
        seen.add(more)
    if len(_logs) >= _LOGS_MAX:
        _logs.clear()
    _logs[name] = records
    return records


def failed_units(dags: list[str] | None = None, since: str | None = None) -> list[str]:
    """Return the unit name of every failed attempt Airflow knows.

    A task instance is listed by its last attempt only, so each failed or retried one is
    asked for its attempts, and every attempt that failed is a unit.

    Args:
        dags: only these dag_ids; None for all.
        since: only task instances started at or after this ISO time.
    """
    from remediator.jobtypes import tasklog
    out = set()
    for dag in dags or ["~"]:
        offset = 0
        while True:
            params = [("limit", str(PAGE)), ("offset", str(offset)), ("order_by", "start_date")]
            params += [("state", s) for s in FAILED_STATES]
            if since:
                params.append(("start_date_gte", since))
            page = get(f"/api/v2/dags/{_q(dag) if dag != '~' else '~'}/dagRuns/~/taskInstances",
                       params) or {}
            tis = page.get("task_instances") or []
            for ti in tis:
                ident = {"dag_id": ti.get("dag_id"), "run_id": ti.get("dag_run_id"),
                         "task_id": ti.get("task_id"), "map_index": ti.get("map_index", -1)}
                mapped = f"/{int(ident['map_index'])}" if (ident["map_index"] or -1) >= 0 else ""
                tries = get(f"{_ti_path(ident)}{mapped}/tries") or {}
                for t in tries.get("task_instances") or [ti]:
                    if t.get("state") in FAILED_STATES and t.get("try_number"):
                        out.add(tasklog.unit_path(ident["dag_id"], ident["run_id"],
                                                  ident["task_id"], ident["map_index"],
                                                  t["try_number"]))
            offset += len(tis)
            if not tis or offset >= (page.get("total_entries") or 0):
                break
    return sorted(out)
