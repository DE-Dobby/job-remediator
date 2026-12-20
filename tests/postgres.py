"""Postgres test setup and helpers for recording failures in the real ledger."""
import datetime
import os
import pathlib

from remediator import ledger, rules
from remediator.core import RunIdentity
from remediator.jobtypes.spark import JOB_TYPE as SPARK

DSN = os.environ.get("REMEDIATOR_TEST_DSN")
SQL = pathlib.Path(__file__).resolve().parent.parent / "infra" / "sql"
MIGRATIONS = tuple(sorted(f.name for f in SQL.glob("*-ops-migrate-*.sql")))
T0 = datetime.datetime(2026, 11, 20, 3, 0, tzinfo=datetime.timezone.utc)


def run_sql(conn, *files):
    with conn.cursor() as cur:
        for f in files:
            cur.execute((SQL / f).read_text())
    conn.commit()


def q(conn, sql, *params):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    conn.commit()
    return rows


def run_of(job="partitions_8", key="r1", attempt=1, dag=None, **kw):
    return RunIdentity(job, key, attempt, scheduler="airflow:test",
                       workflow_id=dag or f"dag_{job}", task_id="run", **kw)


def fail(conn, evidence, run, fixture="partitions_8", minutes=0.0, uid=None):
    """Store one failed attempt of `run` as the collector would have seen it.

    Returns:
        (failure_id, ids, cls, sug)
    """
    ids = ledger.ensure_run(conn, run)
    ev = evidence(fixture)
    name = f"{run.job}-{run.run_key}-t{run.attempt}"
    ev.update(app_name=name, run_id=name,
              failed_at=(T0 + datetime.timedelta(minutes=minutes)).isoformat(),
              unit={"cluster": "c1", "namespace": "spark", "uid": uid or f"uid-{name}"})
    cls = SPARK.classify(ev)
    sug = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                        SPARK.current_value)
    fid = ledger.store_failure(conn, ev, cls, sug, run, ids, SPARK.store_details,
                               signals=SPARK.signals(ev, cls), classifier_ver="1")
    return fid, ids, cls, sug


def decide(conn, fid, cls, sug, action=None, **kw):
    action = action or sug["action"]
    d = {"action": action, "reason": f"test {action}", "error_code": cls["error_code"],
         "failure_mode": cls["failure_mode"], "classifier_ver": "1", "observe_window_s": 3600,
         "env": "reproduction", "delay_s": sug.get("delay_s"), **kw}
    if action == "adjust" and "override" not in kw:
        d["override"] = (sug["suggest_path"], sug["suggest_to"])
    return ledger.decide(conn, fid, d)
