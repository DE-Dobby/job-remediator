"""`remediator doctor --task DAG.TASK`: is this task set up for a verified retry?

Read-only. It fills the declaration's placeholders the way a run would (with the date and
values given to the command), reads the manifest and looks at the table, and says in plain
words what a run would be held for. It reads this process's settings, so run it where the
task runs.
"""
from __future__ import annotations

import datetime
import importlib.util

from remediator import config, declared, ledger, policy_scope
from remediator.doctor import FAIL, OK, WARN, Check

WRAPPER = ("the task must run Spark with `remediator spark-submit -- …` (or "
           "spark_submit.submit in Python); a plain `spark-submit` is never verified")
EXAMPLE = ("declare it once in job_outputs.yaml and run `remediator declare-outputs` "
           "(docs/verification.md#quick-start)")


class _Run:
    identified, run_key = True, "doctor_check_run"


def _table(identifier: str, spec: dict, values: dict) -> Check:
    """Look at the table this run would write, changing nothing."""
    catalog_name = identifier.split(".")[0]
    try:
        from pyiceberg.exceptions import NoSuchTableError

        from remediator.iceberg_check import _load_catalog
        catalog = _load_catalog(catalog_name)
        try:
            table = catalog.load_table(tuple(identifier.split(".")[1:]))
        except NoSuchTableError:
            like = spec.get("create_like")
            if not like:
                return Check(WARN, "table", f"{identifier} does not exist yet",
                             "it must be created empty before the run (your upstream step), "
                             "or declare verify.create_like")
            like = declared.fill(like, values, table=True)
            catalog.load_table(tuple(like.split(".")[1:]))
            return Check(OK, "table", f"{identifier} will be created empty, like {like}")
        snapshot = table.current_snapshot()
        if snapshot or table.metadata.snapshot_log:
            return Check(WARN, "table", f"{identifier} already has data: a run that resolves "
                                        "to it is held",
                         "each input needs a new table; check another --date")
        return Check(OK, "table", f"{identifier} exists and is empty")
    except declared.Held as exc:
        return Check(FAIL, "table", str(exc), "fix verify.create_like")
    except Exception as exc:                   # noqa: BLE001 - any catalog backend
        return Check(FAIL, "catalog", f"'{catalog_name}' cannot be read ({type(exc).__name__})",
                     f"set PYICEBERG_CATALOG__{catalog_name.upper()}__TYPE / __URI / "
                     "__WAREHOUSE as Spark's catalog, and check create_like exists")


def _verify_checks(output: dict, date: str | None, given: dict) -> list[Check]:
    spec, template = output["verify"], output["identifier"]
    out = [Check(OK, "verification", "exact: each run's output is compared with the expected "
                                     "rows from its own source")]
    day = date or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    values = {"ds": day, "ds_nodash": day.replace("-", ""), "run_id": _Run.run_key, **given}
    bad = declared.problems(spec)
    if bad:
        return out + [Check(FAIL, "declaration", bad, EXAMPLE)]
    absent = [p for text in (template, spec["expected"], spec.get("version", ""),
                             spec.get("create_like", ""))
              for p in declared.placeholders(text) if p not in values]
    if absent:
        names = ", ".join(sorted(set(absent)))
        return out + [Check(WARN, "placeholders", f"not checked: no value for {names}",
                            "give each with --var NAME=VALUE; a run takes conf.* from "
                            "dag_run.conf and params.* from the task's params")]
    try:
        target = declared.fill(template, values, table=True)
    except declared.Held as exc:
        return out + [Check(FAIL, "table name", str(exc), "change the identifier")]
    out.append(Check(OK, "table name", f"for {day}: {target}"))
    if "ds" not in "".join(declared.placeholders(template)) and \
            "run_id" not in declared.placeholders(template):
        out.append(Check(WARN, "table name", "it differs only by the values you pass: two "
                                             "runs with the same values collide, and the "
                                             "second is held"))
    try:
        declared.expectation(spec, values)
        out.append(Check(OK, "expected output", f"readable for {day}"))
    except declared.Held as exc:
        later = "does not exist" in str(exc)
        out.append(Check(WARN if later else FAIL, "expected output", str(exc),
                         "the upstream step writes it before the run; check a past date "
                         "with --date" if later else EXAMPLE))
    if importlib.util.find_spec("pyiceberg") is None or importlib.util.find_spec("pyarrow") is None:
        return out + [Check(FAIL, "libraries", "PyIceberg and PyArrow are needed to read the "
                                               "output", "pip install 'job-remediator[iceberg]'")]
    out.append(_table(target, spec, values))
    return out


def _settings() -> list[Check]:
    out = []
    if config.get("REMEDIATOR_HISTORY_URL"):
        out.append(Check(OK, "history url", "set: a failed attempt can be shown to have "
                                            "stopped before its write"))
    else:
        out.append(Check(FAIL, "history url", "REMEDIATOR_HISTORY_URL is not set: nothing can "
                                              "show a failed attempt wrote nothing, so it is "
                                              "never retried",
                         "set it to the History Server's …/api/v1, and turn Spark event logs on"))
    if config.WRITE_EVIDENCE != "on":
        out.append(Check(FAIL, "write evidence", "REMEDIATOR_WRITE_EVIDENCE is off: no retry",
                         "unset it (the default is on)"))
    if config.commit_check_command("iceberg"):
        out.append(Check(FAIL, "commit check", "REMEDIATOR_COMMIT_CHECK_ICEBERG replaces the "
                                               "built-in check, which verification needs",
                         "unset it"))
    maximum = config.OOM_RETRY_MAX
    out.append(Check(OK, "memory retry", f"one bigger retry up to {maximum}" if maximum else
                     "REMEDIATOR_OOM_RETRY_MAX is unset: the rules' ordinary steps apply"))
    return out


def _policy(dag: str, task: str, shared_table: bool) -> list[Check]:
    tags, max_runs = (), None
    if config.AIRFLOW_API_URL:
        from remediator.jobtypes import airflow_api
        try:
            found = airflow_api.get(f"/api/v2/dags/{airflow_api._q(dag)}/details")
            if found is None:
                return [Check(FAIL, "dag", f"Airflow has no DAG '{dag}'",
                              "check the name: --task is DAG_ID.TASK_ID")]
            tags = [t.get("name") if isinstance(t, dict) else t for t in found.get("tags") or []]
            max_runs = found.get("max_active_runs")
        except airflow_api.AirflowApiError:
            pass
    out = []
    mode = policy_scope.covers(dag, task, tags)
    if mode == "act":
        out.append(Check(OK, "airflow policy", "covered, act: a failed attempt can be retried"))
    else:
        out.append(Check(WARN, "airflow policy",
                         f"the cluster policy {'only observes' if mode else 'does not cover'} "
                         "this task here: nothing retries it",
                         "REMEDIATOR_POLICY=act with REMEDIATOR_POLICY_INCLUDE, or "
                         "retry_policy and pre_execute=before_retry in the DAG"))
    if shared_table and max_runs != 1:
        seen = f"is {max_runs}" if max_runs else "cannot be read from here"
        out.append(Check(WARN, "concurrent runs",
                         f"runs share one table and max_active_runs {seen}: two runs at once "
                         "cannot be told apart and are held", "set max_active_runs=1"))
    return out


def checks(conn, name: str, date: str | None = None, given: dict | None = None) -> list[Check]:
    """The checks of one task, named DAG_ID.TASK_ID."""
    dag, dot, task = name.partition(".")
    if not dot or not dag or not task:
        return [Check(FAIL, "task", f"'{name}' is not DAG_ID.TASK_ID")]
    with conn.cursor() as cur:
        cur.execute("SELECT job_id FROM job WHERE scheduler=%s AND workflow_id=%s AND "
                    "task_id=%s", (config.SCHEDULER, dag, task))
        row = cur.fetchone()
    outputs = ledger.job_outputs(conn, row[0], ledger.now(conn)) if row else []
    if not outputs:
        return [Check(FAIL, "declaration", f"{name} declares no output under scheduler "
                                           f"{config.SCHEDULER}: its memory failures are held",
                      EXAMPLE)]
    out, shared = [], False
    if any(o.get("verify") for o in outputs):
        out += _verify_checks(outputs[0], date, given or {}) + _settings()
    elif all(o["kind"] == "iceberg_table" and o["write_mode"] == "append"
             and o["commit_check"] == "iceberg" and o["external_writes"] == "none"
             for o in outputs) and len(outputs) == 1:
        shared = True
        out.append(Check(WARN, "verification", "presence only: an append by this run is "
                         "seen, its contents are not checked, and a table that already has "
                         "data gets no memory retry", "add `verify:` for an exact check: "
                         + EXAMPLE))
        out += _settings()
    else:
        out.append(Check(WARN, "verification", "none: exact verification covers one Iceberg "
                         "table per input (or the PostgreSQL batch table); this task's memory "
                         "failures are held when REMEDIATOR_OOM_RETRY_MAX is set", EXAMPLE))
    with conn.cursor() as cur:
        cur.execute("SELECT a.verification IS NOT NULL FROM attempt a JOIN job_run r "
                    "USING (job_run_id) WHERE r.job_id=%s ORDER BY a.attempt_id DESC LIMIT 1",
                    (row[0],))
        last = cur.fetchone()
    conn.commit()
    if last and not last[0] and any(o.get("verify") for o in outputs):
        out.append(Check(WARN, "task code", "the last recorded attempt was not verified", WRAPPER))
    else:
        out.append(Check(OK, "task code", "cannot be checked from here: " + WRAPPER))
    return out + _policy(dag, task, shared)
