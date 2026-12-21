"""`remediator doctor`: check the setup and say how to fix what is wrong.

Each check prints one line, `ok`, `warn` or `FAIL`, and for the last two what to do. Nothing
is changed: the checks read (the ledger, the History Server, Airflow's API), and the one
call to Airflow that could change something is a dry run.

    ledger        the database answers, and every migration of this version is applied
    history       the Spark History Server answers (for Spark jobs; the write evidence)
    airflow api   a URL, credentials, and permission to clear a task; needed only where
                  the remediator clears tasks or reads logs over the API
    policy        REMEDIATOR_POLICY is a mode, and which DAGs and tasks it covers
    safety        outputs declared, notification channel, pauses, a side judge running

FAIL is every state in which the remediator would do nothing, or could not do what it is
set up to do.

`--task DAG_ID.TASK_ID` checks one task's output verification instead (taskcheck.py).

Exit status 1 when anything is FAIL; warnings do not fail it.
"""
from __future__ import annotations

import dataclasses
import json
import pathlib
import urllib.error
import urllib.request

import psycopg2

from remediator import config, dbinit, ledger, notify

OK, WARN, FAIL = "ok", "warn", "FAIL"


@dataclasses.dataclass
class Check:
    level: str
    name: str
    detail: str
    fix: str = ""


def ledger_checks() -> tuple[list[Check], object]:
    """Connect to the ledger and compare its migrations with this version's. Returns the
    checks and the open connection (None when it could not be opened)."""
    out: list[Check] = []
    try:
        conn = ledger.connect()
    except RuntimeError as exc:
        return [Check(FAIL, "ledger connection", str(exc).strip(),
                      "set REMEDIATOR_DB_DSN (a libpq URL), or REMEDIATOR_DB_HOST/_PORT/_NAME "
                      "with REMEDIATOR_DB_USER and REMEDIATOR_DB_PASSWORD")], None
    except psycopg2.Error as exc:
        why = str(exc).strip().splitlines()[0]
        fix = ("create the database: `remediator db-init --create-db`"
               if "does not exist" in why else
               "start the Postgres, or fix REMEDIATOR_DB_DSN / REMEDIATOR_DB_HOST and _PORT; "
               "from a checkout `make up` starts the local one, the quickstart is "
               "examples/quickstart")
        return [Check(FAIL, "ledger connection", why, fix)], None
    out.append(Check(OK, "ledger connection", "connected"))
    try:
        files = [f.name for f in dbinit.migrations()] + [dbinit.SCHEMA, dbinit.SEED]
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('error_types') IS NOT NULL, "
                        "to_regclass('schema_migration') IS NOT NULL")
            schema, versioned = cur.fetchone()
            applied = set()
            if versioned:
                cur.execute("SELECT name FROM schema_migration")
                applied = {r[0] for r in cur.fetchall()}
        conn.commit()
        if not schema:
            out.append(Check(FAIL, "ledger schema", "the database has no ledger tables",
                             "run `remediator db-init` (safe to run again)"))
        elif not versioned:
            out.append(Check(WARN, "ledger migrations",
                             "the schema is there but its migrations were not recorded "
                             "(it was made by an older version)",
                             "run `remediator db-init`: it is safe to run again and records "
                             "them (docs/upgrade.md)"))
        else:
            missing = [f for f in files if f not in applied]
            if missing:
                out.append(Check(FAIL, "ledger migrations",
                                 f"{len(missing)} not applied: {', '.join(sorted(missing)[:4])}"
                                 + (" ..." if len(missing) > 4 else ""),
                                 "run `remediator db-init` (docs/upgrade.md)"))
            else:
                out.append(Check(OK, "ledger migrations",
                                 f"all {len(files)} files applied (latest {sorted(files)[-1]})"))
    except FileNotFoundError as exc:
        out.append(Check(WARN, "ledger migrations", str(exc), "reinstall the package"))
    except psycopg2.Error as exc:
        conn.rollback()
        out.append(Check(FAIL, "ledger migrations", str(exc).strip().splitlines()[0],
                         "run `remediator db-init`"))
    return out, conn


def history_check() -> Check:
    """The Spark History Server answers."""
    url = f"{config.HISTORY_URL}/applications?limit=1"
    fix = ("set REMEDIATOR_HISTORY_URL to the History Server's REST base "
           "(http://host:18080/api/v1). Without it a Spark job's writes are 'unknown', so a "
           "job not declared re-run safe gets no re-run of the remediator's own; ignore this "
           "if you do not run Spark")
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            json.load(r)
        return Check(OK, "history server", f"{config.HISTORY_URL} answers")
    except urllib.error.HTTPError as exc:
        return Check(WARN, "history server", f"{config.HISTORY_URL} answered HTTP {exc.code}", fix)
    except Exception as exc:                   # noqa: BLE001
        return Check(WARN, "history server",
                     f"{config.HISTORY_URL} is not reachable ({type(exc).__name__})", fix)


def airflow_checks() -> tuple[list[Check], list[dict]]:
    """Airflow's REST API: URL, credentials, and permission to clear a task. Returns the
    checks and the DAGs the API listed (for the policy scope)."""
    from remediator.jobtypes import airflow_api
    needs = [why for on, why in (
        (config.JUDGE_MODE == "async", "REMEDIATOR_JUDGE_MODE=async"),
        (bool(config.MANAGED_RETRY), "REMEDIATOR_MANAGED_RETRY"),
        (config.AIRFLOW_LOG_SOURCE == "api" or config.SPARK_COLLECTOR == "airflow_api",
         "reading task logs over the API")) if on]
    need = bool(needs)
    if not config.AIRFLOW_API_URL:
        if need:
            return [Check(FAIL, "airflow api",
                          f"REMEDIATOR_AIRFLOW_API_URL is not set, and {', '.join(needs)} "
                          f"needs it: that part does nothing",
                          "set REMEDIATOR_AIRFLOW_API_URL=http://<airflow>:8080 and "
                          "REMEDIATOR_AIRFLOW_API_USER/_PASSWORD (or _TOKEN)")], []
        return [Check(OK, "airflow api",
                      "REMEDIATOR_AIRFLOW_API_URL is not set: not needed to judge and retry "
                      "inside the task. A DAG tagged `remediator:retry` (managed retries) "
                      "would need it")], []
    out: list[Check] = []
    try:
        airflow_api.token()
    except airflow_api.AirflowApiError as exc:
        return [Check(FAIL, "airflow api credentials", str(exc),
                      "export REMEDIATOR_AIRFLOW_API_TOKEN, or REMEDIATOR_AIRFLOW_API_USER and "
                      "REMEDIATOR_AIRFLOW_API_PASSWORD, in the environment of the process that "
                      "judges (not .env)")], []
    try:
        dags = (airflow_api.get("/api/v2/dags", [("limit", "100")]) or {}).get("dags") or []
    except airflow_api.AirflowApiError as exc:
        return [Check(FAIL, "airflow api", str(exc),
                      "check REMEDIATOR_AIRFLOW_API_URL and that the account may read DAGs")], []
    out.append(Check(OK, "airflow api", f"{config.AIRFLOW_API_URL} answers, {len(dags)} DAG(s) "
                                       f"listed, credentials accepted"))
    if dags:
        try:
            airflow_api.post(f"/api/v2/dags/{airflow_api._q(dags[0]['dag_id'])}/clearTaskInstances",
                             {"dry_run": True, "only_failed": True})
            out.append(Check(OK, "airflow clear permission",
                             "the account may clear task instances (dry run)"))
        except airflow_api.AirflowApiError as exc:
            level = FAIL if need else WARN
            out.append(Check(level, "airflow clear permission", str(exc),
                             "the side judge re-runs a task by clearing it: give the account "
                             "edit rights on DAG runs and task instances"))
    return out, dags


def policy_checks(dags: list[dict]) -> list[Check]:
    """REMEDIATOR_POLICY and what it covers."""
    from remediator import policy_scope as ap
    raw = (config.get("REMEDIATOR_POLICY", "off") or "off").strip()
    if config.POLICY not in ("observe", "act"):
        typo = raw.lower() not in ("off", "")
        return [Check(FAIL, "policy",
                      f"REMEDIATOR_POLICY={raw!r} is {'not a mode: treated as off' if typo else 'off'}"
                      ": no task is judged",
                      "set REMEDIATOR_POLICY=observe (record only), then act, where Airflow runs "
                      "(the DAG processor and the workers)")]
    out = [Check(OK, "policy", f"REMEDIATOR_POLICY={config.POLICY}")]
    if not dags:
        out.append(Check(WARN, "policy scope",
                         f"which tasks are covered cannot be listed without the Airflow API; "
                         f"include={list(config.POLICY_INCLUDE) or 'nothing'}, "
                         f"exclude={list(config.POLICY_EXCLUDE) or 'nothing'}; tagged DAGs "
                         f"('remediator') are covered",
                         "tag a DAG `remediator`, or set REMEDIATOR_POLICY_INCLUDE=dag_id,..."))
        return out
    covered = []
    for d in dags:
        tags = [t.get("name") if isinstance(t, dict) else t for t in d.get("tags") or []]
        # a DAG is covered when any of its tasks is; the API lists tasks per DAG
        try:
            from remediator.jobtypes import airflow_api
            tasks = (airflow_api.get(f"/api/v2/dags/{airflow_api._q(d['dag_id'])}/tasks") or {}
                     ).get("tasks") or []
        except Exception:                      # noqa: BLE001
            tasks = []
        ids = [t.get("task_id") for t in tasks] or [""]
        modes = {ap.covers(d["dag_id"], t or "", tags) for t in ids} - {None}
        if modes:
            covered.append((d["dag_id"], sorted(modes)[0]))
    if covered:
        out.append(Check(OK, "policy scope", f"{len(covered)} of {len(dags)} DAG(s) covered: "
                         + ", ".join(f"{d} ({m})" for d, m in covered[:8])
                         + (" ..." if len(covered) > 8 else "")))
    else:
        out.append(Check(FAIL, "policy scope", f"none of the {len(dags)} DAG(s) is covered",
                         "tag a DAG `remediator` (or `remediator:observe`), or set "
                         "REMEDIATOR_POLICY_INCLUDE=dag_id,dag_id.task_id,... "
                         "(docs/airflow.md#which-tasks)"))
    return out


def runtime_checks() -> list[Check]:
    """The Airflow this interpreter has can run a retry policy."""
    try:
        import airflow
    except ImportError:
        return [Check(WARN, "airflow", "not installed in this Python: run doctor where the "
                      "workers run to check the Airflow version",
                      "pip install 'job-remediator[airflow]' there")]
    try:
        from airflow.sdk import RetryPolicy  # noqa: F401
    except ImportError:
        return [Check(FAIL, "airflow", f"Airflow {airflow.__version__} has no retry policy: "
                      f"nothing is judged", "use Airflow 3.3 or 3.4")]
    return [Check(OK, "airflow", f"Airflow {airflow.__version__}")]


def log_checks() -> list[Check]:
    """The task log directory: the policy judges a failure from the attempt's own log."""
    if config.AIRFLOW_LOG_SOURCE != "dir":
        return []
    try:
        from airflow.configuration import conf
        airflows = pathlib.Path(conf.get("logging", "base_log_folder"))
    except Exception:                          # noqa: BLE001  no Airflow here
        airflows = None
    path = pathlib.Path(config.AIRFLOW_LOG_DIR) if config.AIRFLOW_LOG_DIR else airflows
    if path is None:
        return []
    fix = ("unset REMEDIATOR_AIRFLOW_LOG_DIR to read where Airflow writes, or point it at "
           "that directory")
    holds = path.is_dir() and any(path.glob("dag_id=*"))
    if config.AIRFLOW_LOG_DIR and not path.is_dir():
        return [Check(FAIL, "task logs", f"{path} is not a directory: nothing is judged", fix)]
    if config.AIRFLOW_LOG_DIR and not holds and airflows and any(airflows.glob("dag_id=*")):
        return [Check(FAIL, "task logs", f"{path} holds no task log but {airflows} does: "
                      f"nothing is judged", fix)]
    if not holds:
        return [Check(WARN, "task logs", f"{path} holds no task log yet", "run a task, then "
                      "run doctor again where the workers run")]
    return [Check(OK, "task logs", f"read from {path}")]


def safety_checks(conn) -> list[Check]:
    """Declared outputs, notification channels, pauses."""
    out = []
    if conn is not None:
        try:
            with conn.cursor() as cur:
                cur.execute("""SELECT count(*) FROM job j WHERE tagged_safe OR EXISTS (
                               SELECT FROM job_output o WHERE o.job_id = j.job_id
                               AND o.source = 'declared' AND o.valid_to IS NULL)""")
                declared = cur.fetchone()[0]
                cur.execute("""SELECT count(*) FILTER (WHERE source <> 'auto'), count(*)
                               FROM pause WHERE resumed_at IS NULL
                               AND (expires_at IS NULL OR expires_at > now())""")
                manual, paused = cur.fetchone()
                cur.execute("""SELECT count(*) FROM judge_queue WHERE state = 'pending'
                               AND queued_at < now() - interval '10 minutes'""")
                stuck = cur.fetchone()[0]
            conn.commit()
            if declared:
                out.append(Check(OK, "declared outputs",
                                 f"{declared} job(s) are declared or tagged for re-running"))
            else:
                out.append(Check(
                    WARN, "declared outputs",
                    "no job is marked safe to re-run yet: the remediator changes no setting "
                    "and adds no attempt"
                    + (", and holds every re-run that may write twice (REMEDIATOR_STRICT=on)"
                       if config.STRICT else "; Airflow's own retries run as configured"),
                    "tag a DAG `remediator:rerun-safe` where running a task again is "
                    "harmless, or list its outputs with `remediator declare-outputs` "
                    "(docs/rerun-safety.md); `remediator report` lists the jobs that failed "
                    "without it"))
            if stuck:
                out.append(Check(FAIL, "side judge", f"{stuck} failure(s) have waited over 10 "
                                 f"minutes: nothing is judging the queue",
                                 "keep `remediator judge-pending --loop` running"))
            if paused:
                out.append(Check(FAIL if manual else WARN, "pause",
                                 f"{paused} pause(s) active: " +
                                 ("re-runs are stopped there" if manual else
                                  "the remediator's own runs are stopped (mass-failure trip)"),
                                 "`remediator paused` lists them, `remediator resume` ends them"))
        except psycopg2.Error:
            conn.rollback()
    names = notify.channels()
    out.append(Check(OK if names else WARN, "notifications",
                     "log" + "".join(f", {n}" for n in names) if names else
                     "the log only: an escalation is a line in the task log",
                     "" if names else "set REMEDIATOR_NOTIFY=slack,webhook and the URLs "
                     "(docs/notify.md); `remediator notify test` checks them"))
    if config.RERUN_UNKNOWN == "allow":
        out.append(Check(WARN, "re-run safety",
                         "REMEDIATOR_RERUN_UNKNOWN=allow: jobs with undeclared outputs ARE re-run",
                         "remove the setting to hold them (the default), or declare their outputs"))
    return out


def run(log=print, task: str | None = None, date: str | None = None,
        variables: dict | None = None) -> int:
    """Run every check, print them, and return the exit status. With `task` (DAG_ID.TASK_ID),
    check the ledger and whether that task is set up for a verified retry."""
    checks, conn = ledger_checks()
    if task:
        from remediator import taskcheck
        if conn is not None and not any(c.level == FAIL for c in checks):
            checks += taskcheck.checks(conn, task, date, variables)
    else:
        checks.append(history_check())
        air, dags = airflow_checks()
        checks += (runtime_checks() + air + policy_checks(dags) + log_checks()
                   + safety_checks(conn))
    if conn is not None:
        conn.close()
    for c in checks:
        log(f"[{c.level:<4}] {c.name}: {c.detail}")
        if c.fix and c.level != OK:
            log(f"        fix: {c.fix}")
    bad = sum(c.level == FAIL for c in checks)
    warn = sum(c.level == WARN for c in checks)
    log("")
    log(f"{len(checks) - bad - warn} ok, {warn} warning(s), {bad} problem(s)")
    return 1 if bad else 0
