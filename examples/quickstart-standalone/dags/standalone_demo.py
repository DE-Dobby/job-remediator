"""Sample DAGs for the small-team quickstart (docs/small-team-setup.md). Nothing here imports
the remediator except the commands of the Spark tasks that call its wrapper: the DAGs are
tagged `remediator`, and the cluster policy covers them.

    demo_spark_standalone   spark-submit in client mode against the Standalone master, called
                            plainly, through `remediator spark-submit`, and with
                            `remediator spark-args`; a job that cannot get a worker; two jobs
                            that outlive their execution_timeout (one hung, one slow); an
                            Iceberg load through the REST catalog onto S3-compatible storage
    demo_plain_tasks        tasks that are not Spark: data checks, a lag monitor, SSH, HTTP,
                            databases, object storage, a PyIceberg catalog, a missing module
    demo_timeouts           plain tasks killed by their execution_timeout, hung and slow
    demo_retries_zero       tasks with retries=0: escalated and told, held, and re-run by the
                            remediator when the DAG name says it may

Most failures are real: a closed port, a wrong password, a service that answers 429 and 503,
a bucket that does not exist, a module that is not installed. A few cannot be produced by a
stack this small (a database deadlock, S3 SlowDown, a catalog's expired token, a remote
command's exit status); those tasks raise the exception the library raises, with the message
it prints, and are marked "simulated" below.
"""
from __future__ import annotations

import datetime
import pathlib
import time

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, get_current_context, task

OUT = pathlib.Path("/out")
STATE = OUT / "state"
SPARK = "--master spark://spark-master:7077"
START = pendulum.datetime(2026, 1, 1, tz="UTC")
FAST = {"retries": 2, "retry_delay": datetime.timedelta(seconds=5)}


def dag(dag_id, tags=()):
    return DAG(dag_id=dag_id, schedule=None, start_date=START, catchup=False, max_active_runs=1,
               tags=["remediator", "standalone-demo", *tags])


def first_tries_fail(name, n=1):
    """True for the first `n` tries of a name within one DAG run: a service that recovers."""
    ctx = get_current_context()
    STATE.mkdir(parents=True, exist_ok=True)
    mark = STATE / f"{name}-{ctx['run_id'].replace(':', '_')}"
    seen = int(mark.read_text()) if mark.exists() else 0
    mark.write_text(str(seen + 1))
    return seen < n


def done(name):
    """What a task that wrote nothing else leaves: its result, overwritten each time."""
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.ok").write_text(datetime.datetime.now(datetime.timezone.utc).isoformat())


def spark_bash(task_id, command, ok=None, **kw):
    if ok:                                  # what the job leaves behind (job_outputs.yaml)
        command += f" && date -u > /out/{ok}.ok"
    return BashOperator(task_id=task_id, bash_command=command, pool="spark",
                        **{**FAST, "priority_weight": 10 if ok else 1, **kw})


# ------------------------------------------------------------------ Spark Standalone

OOM = f"{SPARK} --executor-memory 512m --driver-memory 512m /opt/jobs/oom_executor.py"

with dag("demo_spark_standalone", ["spark"]):
    # A plain spark-submit: the executor runs out of memory. The remediator finds what it ran
    # with from the command in the log and the master, decides to raise executor.memory, and
    # cannot apply it: the task takes no setting. It says so and tells a person.
    spark_bash("oom_plain", f"spark-submit --name oom_plain {OOM}", ok="oom_plain")
    # The same job through the wrapper: the setting is applied to the next attempt.
    spark_bash("oom_wrapper", f"remediator spark-submit --job oom_wrapper -- --name oom_wrapper {OOM}", ok="oom_wrapper")
    # The same job with the options added to the command by `remediator spark-args`.
    spark_bash("oom_args", "spark-submit --name oom_args "
                           f"{SPARK} --executor-memory 512m --driver-memory 512m "
                           f"$(remediator spark-args --job oom_args --master spark://spark-master:7077) "
                           "/opt/jobs/oom_executor.py", ok="oom_args")
    # An executor larger than the worker: the driver waits for ever; the deadline ends it.
    spark_bash("oversized_executor",
               f"spark-submit --name oversized_executor {SPARK} --executor-memory 6g "
               "/opt/jobs/trivial.py", ok="oversized",
               execution_timeout=datetime.timedelta(seconds=90))
    # Tasks that stop finishing, and tasks that keep finishing but not fast enough.
    spark_bash("stuck_job", f"spark-submit --name stuck_job {SPARK} --executor-memory 512m "
                            "/opt/jobs/stuck_stage.py",
               execution_timeout=datetime.timedelta(seconds=150))
    spark_bash("slow_job", f"spark-submit --name slow_job {SPARK} --executor-memory 512m "
                           "/opt/jobs/slow_tasks.py",
               execution_timeout=datetime.timedelta(seconds=90))
    # Iceberg through the REST catalog, files on S3-compatible storage. Writes the partition
    # whole, so a second run leaves the same rows.
    spark_bash("iceberg_load", f"spark-submit --name iceberg_load {SPARK} --executor-memory 512m "
                               "--driver-memory 512m /opt/jobs/iceberg_load.py $(date -u +%F)", retries=1)


# ------------------------------------------------------------------ plain tasks

with dag("demo_plain_tasks", ["plain"]):
    import json
    import urllib.request

    @task(**FAST)
    def dq_orders_check():
        """A data check that finds bad rows. Never re-run: the data does not change."""
        from airflow.sdk.exceptions import AirflowException
        raise AirflowException("Test failed.\nQuery:\nSELECT count(*) FROM mart.orders WHERE "
                               "order_id IS NULL\nResults:\n(14,)")

    @task(**FAST)
    def freshness_monitor():
        """A lag monitor: the data is late on the first try, there on the next."""
        from airflow.sdk.exceptions import AirflowException
        if first_tries_fail("freshness"):
            raise AirflowException("data is stale: max(updated_at)=2026-03-02 03:00 is older "
                                   "than 6 hours")
        done("freshness_monitor")

    @task(**FAST)
    def ssh_closed_port():
        """Real: an SSH connection to a port nothing listens on."""
        from airflow.providers.ssh.hooks.ssh import SSHHook
        SSHHook(remote_host="127.0.0.1", port=2222, username="etl", conn_timeout=3).get_conn()

    @task(**FAST)
    def ssh_remote_127():
        """Simulated: the remote command was not found (SSHOperator's own message)."""
        from airflow.sdk.exceptions import AirflowException
        raise AirflowException("SSH operator error: exit status = 127")

    @task(**FAST)
    def ssh_auth_refused():
        """Simulated: the server refused the key (paramiko's own exception)."""
        import paramiko
        raise paramiko.AuthenticationException("Authentication failed.")

    def _get(path):
        import requests
        r = requests.get(f"http://flaky:8000{path}", timeout=5)
        r.raise_for_status()
        return r.json()

    @task(**FAST)
    def http_rate_limited():
        """Real: a service that answers 429 twice."""
        _get("/orders/1")
        done("http_rate_limited")

    @task(**FAST)
    def http_unavailable():
        """Real: a service that answers 503 once."""
        _get("/report/1")
        done("http_unavailable")

    @task(**FAST)
    def http_not_found():
        """Real: a request that is wrong. Sending it again gives the same answer."""
        _get("/missing")

    @task(**FAST)
    def db_closed_port():
        """Real: a database that is not listening."""
        import psycopg2
        psycopg2.connect(host="postgres", port=5999, user="etl", password="x", dbname="ops",
                         connect_timeout=3)

    @task(**FAST)
    def db_wrong_password():
        """Real: a login the database refuses."""
        import psycopg2
        psycopg2.connect(host="postgres", port=5432, user="quickstart", password="wrong",
                         dbname="ops", connect_timeout=3)

    @task(**FAST)
    def db_deadlock():
        """Simulated: the database rolled the transaction back (psycopg2's own exception)."""
        from psycopg2 import errors
        raise errors.DeadlockDetected("deadlock detected\nDETAIL:  Process 4411 waits for "
                                      "ShareLock on transaction 9120; blocked by process 4398.")

    @task(**FAST)
    def import_missing():
        """Real: a module that is not installed."""
        import great_expectations  # noqa: F401

    @task(**FAST)
    def s3_slowdown():
        """Simulated: the object store asked for a lower request rate (boto3's own error)."""
        from botocore.exceptions import ClientError
        raise ClientError({"Error": {"Code": "SlowDown",
                                     "Message": "Please reduce your request rate."}}, "PutObject")

    @task(**FAST)
    def s3_no_bucket():
        """Real: a bucket that does not exist, asked of the S3-compatible store."""
        import boto3
        boto3.client("s3", endpoint_url="http://s3:8333").head_bucket(Bucket="no-such-bucket")

    @task(**FAST)
    def iceberg_no_table():
        """Real: a table the REST catalog does not have (PyIceberg)."""
        from pyiceberg.catalog import load_catalog
        load_catalog("lake", uri="http://iceberg-rest:8181").load_table("sales.no_such_table")

    @task(**FAST)
    def iceberg_token_expired():
        """Simulated: the catalog says the authorization expired (PyIceberg's own exception)."""
        from pyiceberg.exceptions import AuthorizationExpiredError
        raise AuthorizationExpiredError("Credentials have timed out")

    @task(**FAST)
    def iceberg_commit_conflict():
        """Simulated: another writer committed first (PyIceberg's own exception)."""
        from pyiceberg.exceptions import CommitFailedException
        raise CommitFailedException("Requirement failed: branch main has changed: expected id "
                                    "4118 != 4121")

    @task(**FAST)
    def reconcile():
        """A failure nothing here recognises: it stays unknown and is escalated."""
        raise RuntimeError("Reconciliation difference 0.07 exceeds tolerance 0.05")

    for t in (dq_orders_check, freshness_monitor, ssh_closed_port, ssh_remote_127, ssh_auth_refused,
              http_rate_limited, http_unavailable, http_not_found, db_closed_port,
              db_wrong_password, db_deadlock, import_missing, s3_slowdown, s3_no_bucket,
              iceberg_no_table, iceberg_token_expired, iceberg_commit_conflict, reconcile):
        t()


# ------------------------------------------------------------------ deadlines

with dag("demo_timeouts", ["plain"]):
    @task(retries=1, retry_delay=datetime.timedelta(seconds=5),
          execution_timeout=datetime.timedelta(seconds=100))
    def hung():
        """Prints twice and then waits for something that never comes."""
        print("connected", flush=True)
        print("waiting for the export", flush=True)
        time.sleep(3600)

    @task(retries=1, retry_delay=datetime.timedelta(seconds=5),
          execution_timeout=datetime.timedelta(seconds=100))
    def slow():
        """Works the whole time and prints as it goes; the deadline is too short for it."""
        for i in range(60):
            print(f"exported {i * 1000} rows", flush=True)
            time.sleep(5)

    hung()
    slow()


# ------------------------------------------------------------------ retries=0

with DAG(dag_id="demo_retries_zero", schedule=None, start_date=START, catchup=False,
         max_active_runs=1, tags=["remediator", "standalone-demo", "plain"]):
    @task(retries=0)
    def check_fails():
        """No retries and a failed data check: escalated, a person is told."""
        from airflow.sdk.exceptions import AirflowException
        raise AirflowException("Test failed.\nQuery:\nSELECT count(*) FROM mart.orders\nResults:\n(0,)")

    @task(retries=0)
    def unmanaged_503():
        """No retries and a 503: the rules would wait and run it again; nothing may, so a
        person is told what they would have done."""
        _get_503("report503-unmanaged")

    @task(retries=0)
    def managed_503():
        """The same, in a DAG whose tasks are `managed_*`: the remediator clears the task
        after the rule's wait and the second try finds the service up."""
        _get_503("report503")

    def _get_503(name):
        import requests
        if first_tries_fail(name):
            requests.get(f"http://flaky:8000/report/{name}", timeout=5).raise_for_status()
        done(name)

    check_fails()
    unmanaged_503()
    managed_503()
