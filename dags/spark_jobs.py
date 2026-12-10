"""One DAG per job: on failure it judges the cause and re-runs with a changed setting.

When a task fails, the RetryPolicy collects, classifies, suggests and writes one
override; the next attempt reads the job's overrides and submits with them.

All of that is in remediator/ (core + the Airflow adapter). This file only says which
jobs exist and how a job's manifest is rendered from faults/jobs.yaml.
"""

from __future__ import annotations

import pathlib
import sys

import pendulum
import yaml
from airflow.sdk import DAG

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "faults"))

import submit  # noqa: E402
from remediator import config  # noqa: E402
from remediator.adapters.airflow import Remediate  # noqa: E402
from remediator.adapters.airflow_spark import RemediatedSparkJob  # noqa: E402

JOBS_FILE = ROOT / "faults" / "jobs.yaml"


def render(job: str, name: str, settings: dict) -> str:
    """Render the SparkApplication manifest for one attempt, overrides applied.

    The manifest mounts the job code from the spark-jobs ConfigMap, so that is synced
    first: without it the driver pod waits in ContainerCreating until the task times out.
    """
    submit.sync_jobs_configmap()
    cfg = yaml.safe_load(JOBS_FILE.read_text())
    spec = submit.resolve(cfg, job, [f"{path}={value}" for path, value in settings.items()])
    return yaml.safe_dump(submit.build_manifest(cfg, job, spec, name, submit.load_env()),
                          sort_keys=False)


def build(job: str, timeout_s: int | None = None) -> DAG:
    """Build the DAG for one job.

    Args:
        timeout_s: the job's deadline (`timeout_s` in faults/jobs.yaml), or None for
            no deadline. A job still running after it is judged as a hang and stopped.
    """
    with DAG(
        dag_id=f"spark_{job}",
        schedule=None,
        start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        tags=["spark", "remediation"],
    ) as dag:
        RemediatedSparkJob(
            task_id="run",
            job=job,
            render=render,
            namespace=config.NAMESPACE,
            kubernetes_conn_id="kubernetes_default",
            delete_on_termination=False,
            reattach_on_restart=False,
            random_name_suffix=True,
            get_logs=False,
            retries=config.MAX_TRIES - 1,
            retry_delay=pendulum.duration(seconds=15),
            execution_timeout=pendulum.duration(seconds=timeout_s) if timeout_s else None,
            retry_policy=Remediate(job, workflow_id=f"spark_{job}", task_id="run"),
        )
    return dag


for _job, _spec in yaml.safe_load(JOBS_FILE.read_text())["jobs"].items():
    globals()[f"dag_{_job}"] = build(_job, (_spec or {}).get("timeout_s"))
