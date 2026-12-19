"""Failures of a common small-team setup, written as the task logs they leave.

Airflow 3.4 with LocalExecutor; Spark Standalone called from a BashOperator or a subprocess;
tasks that check data, watch lag and freshness, run commands over SSH, call HTTP services,
talk to databases, read and write S3-compatible storage and an Iceberg REST catalog.

Every sample is a hand-written task log in Airflow 3's JSON-lines form, built by `log()`:
the exception text is the one the named library prints (requests, paramiko, psycopg2, MySQL,
botocore, PyIceberg, the Airflow providers), and every host, table and path is made up. None
was captured from a production system. `EXPECT` is what the classifier must say; the samples
whose expectation is `unknown` are failures this release still does not recognise, kept so that
the unknown ratio measured on them is honest.

    sample name -> {exception, output, expect, ...}

    exception   (type, value) of the exception the task failed with
    output      lines the task's command or code printed before it failed; a plain string is
                printed 1 s after the previous line, [t, text] at t seconds
    duration    seconds the task ran before it failed (default: the last output + 1)
    expect      (error_code, failure_mode)
"""
from __future__ import annotations

import json

AF = "airflow.sdk.exceptions.AirflowException"
BASH = (AF, "Bash command failed. The command returned a non-zero exit code {}.")
T0 = "2026-03-02T01:00:00"

SAMPLES: dict[str, dict] = {
    # --- SSH
    "ssh_auth_publickey": dict(
        exception=("paramiko.ssh_exception.AuthenticationException", "Authentication failed."),
        output=["Connecting to deploy@10.0.0.9"], expect=("auth_rejected", "ssh_auth")),
    "ssh_auth_bash": dict(
        exception=(BASH[0], BASH[1].format(255)),
        output=["deploy@10.0.0.9: Permission denied (publickey,password)."],
        expect=("auth_rejected", "ssh_auth")),
    "ssh_host_key": dict(
        exception=(BASH[0], BASH[1].format(255)),
        output=["Host key verification failed."], expect=("auth_rejected", "ssh_auth")),
    "ssh_connect_refused": dict(
        exception=("paramiko.ssh_exception.NoValidConnectionsError",
                   "[Errno None] Unable to connect to port 22 on 10.0.0.9"),
        output=["Establishing SSH connection to remote host"],
        expect=("service_unreachable", "ssh_connect")),
    "ssh_connect_timeout_bash": dict(
        exception=(BASH[0], BASH[1].format(255)),
        output=["ssh: connect to host 10.0.0.9 port 22: Connection timed out"],
        expect=("service_unreachable", "ssh_connect")),
    "ssh_banner": dict(
        exception=("paramiko.ssh_exception.SSHException", "Error reading SSH protocol banner"),
        output=[], expect=("service_unreachable", "ssh_connect")),
    "ssh_exit_1": dict(
        exception=(AF, "SSH operator error: exit status = 1"),
        output=["Running command: /opt/jobs/refresh_marts.sh", "refresh failed: table locked"],
        expect=("remote_command_failed", "remote_exit")),
    "ssh_exit_127": dict(
        exception=(AF, "SSH operator error: exit status = 127"),
        output=["bash: /opt/jobs/refresh_marts.sh: No such file or directory"],
        expect=("remote_command_failed", "remote_missing_command")),
    "ssh_exit_137": dict(
        exception=(AF, "SSH operator error: exit status = 137"),
        output=["Killed"], expect=("remote_command_failed", "remote_killed")),
    "ssh_exit_255": dict(
        exception=(AF, "SSH operator error: exit status = 255"),
        output=[], expect=("remote_command_failed", "ssh_error")),
    "ssh_cmd_timeout": dict(
        exception=(AF, "SSH command timed out"), output=["Running command: sleep 3600"],
        expect=("remote_command_failed", "remote_timeout")),
    # --- HTTP
    "http_429_requests": dict(
        exception=("requests.exceptions.HTTPError",
                   "429 Client Error: Too Many Requests for url: https://api.example.test/v1/orders?page=3"),
        output=["fetching page 3"], expect=("http_rate_limited", "429")),
    "http_429_airflow": dict(
        exception=(AF, "429:Too Many Requests"), output=[],
        expect=("http_rate_limited", "429")),
    "http_503_airflow": dict(
        exception=(AF, "503:Service Unavailable"), output=[],
        expect=("http_server_error", "503")),
    "http_502_requests": dict(
        exception=("requests.exceptions.HTTPError",
                   "502 Server Error: Bad Gateway for url: https://api.example.test/v1/customers"),
        output=[], expect=("http_server_error", "502")),
    "http_500_httpx": dict(
        exception=("httpx.HTTPStatusError",
                   "Server error '500 Internal Server Error' for url 'https://api.example.test/v1/export'"),
        output=[], expect=("http_server_error", "500")),
    "http_504_aiohttp": dict(
        exception=("airflow.providers.http.exceptions.HttpErrorException",
                   "504:Gateway Timeout"), output=[], expect=("http_server_error", "504")),
    "http_404": dict(
        exception=("requests.exceptions.HTTPError",
                   "404 Client Error: Not Found for url: https://api.example.test/v1/reports/2026-03-01"),
        output=[], expect=("http_client_error", "404")),
    "http_422": dict(
        exception=(AF, "422:Unprocessable Entity"), output=[],
        expect=("http_client_error", "422")),
    "http_401": dict(
        exception=("requests.exceptions.HTTPError",
                   "401 Client Error: Unauthorized for url: https://api.example.test/v1/orders"),
        output=[], expect=("auth_rejected", "http_401")),
    "http_403": dict(
        exception=("requests.exceptions.HTTPError",
                   "403 Client Error: Forbidden for url: https://api.example.test/v1/orders"),
        output=[], expect=("permission_denied", "forbidden")),
    "http_connect_timeout": dict(
        exception=("requests.exceptions.ConnectTimeout",
                   "HTTPSConnectionPool(host='api.example.test', port=443): Max retries exceeded with "
                   "url: /v1/orders (Caused by ConnectTimeoutError(<urllib3.connection.HTTPSConnection "
                   "object at 0x7f3c>, 'Connection to api.example.test timed out. (connect timeout=10)'))"),
        output=[], expect=("service_unreachable", "connect_timeout")),
    "http_read_timeout": dict(
        exception=("requests.exceptions.ReadTimeout",
                   "HTTPSConnectionPool(host='api.example.test', port=443): Read timed out. (read timeout=30)"),
        output=[], expect=("http_read_timeout", "http")),
    "http_refused": dict(
        exception=("requests.exceptions.ConnectionError",
                   "HTTPConnectionPool(host='10.0.0.7', port=8080): Max retries exceeded with url: /health "
                   "(Caused by NewConnectionError('<urllib3.connection.HTTPConnection object at 0x7f>: "
                   "Failed to establish a new connection: [Errno 111] Connection refused'))"),
        output=[], expect=("service_unreachable", "connection_refused")),
    "http_dns": dict(
        exception=("requests.exceptions.ConnectionError",
                   "HTTPSConnectionPool(host='api.example.test', port=443): Max retries exceeded with url: / "
                   "(Caused by NameResolutionError(\"<urllib3.connection.HTTPSConnection object at 0x7f>: "
                   "Failed to resolve 'api.example.test' ([Errno -2] Name or service not known)\"))"),
        output=[], expect=("host_unreachable", "dns")),
    # --- databases
    "db_refused": dict(
        exception=("psycopg2.OperationalError",
                   "connection to server at \"pg.internal.test\" (10.0.0.4), port 5432 failed: "
                   "Connection refused\n\tIs the server running on that host and accepting TCP/IP connections?"),
        output=[], expect=("db_unavailable", "connection_refused")),
    "db_starting_up": dict(
        exception=("psycopg2.OperationalError",
                   "connection to server at \"pg.internal.test\" (10.0.0.4), port 5432 failed: "
                   "FATAL:  the database system is starting up"),
        output=[], expect=("db_unavailable", "starting_up")),
    "db_too_many_clients": dict(
        exception=("psycopg2.OperationalError",
                   "connection to server at \"pg.internal.test\" (10.0.0.4), port 5432 failed: "
                   "FATAL:  sorry, too many clients already"),
        output=[], expect=("db_unavailable", "too_many_connections")),
    "db_connect_timeout": dict(
        exception=("psycopg2.OperationalError",
                   "connection to server at \"pg.internal.test\" (10.0.0.4), port 5432 failed: timeout expired"),
        output=[], expect=("db_unavailable", "connect_timeout")),
    "db_mysql_2003": dict(
        exception=("sqlalchemy.exc.OperationalError",
                   "(pymysql.err.OperationalError) (2003, \"Can't connect to MySQL server on "
                   "'mysql.internal.test' ([Errno 111] Connection refused)\")\n(Background on this error "
                   "at: https://sqlalche.me/e/20/e3q8)"),
        output=[], expect=("db_unavailable", "connection_refused")),
    "db_auth": dict(
        exception=("psycopg2.OperationalError",
                   "connection to server at \"pg.internal.test\" (10.0.0.4), port 5432 failed: "
                   "FATAL:  password authentication failed for user \"etl\""),
        output=[], expect=("auth_rejected", "db_auth")),
    "db_mysql_denied": dict(
        exception=("sqlalchemy.exc.OperationalError",
                   "(pymysql.err.OperationalError) (1045, \"Access denied for user 'etl'@'10.0.0.3' "
                   "(using password: YES)\")"),
        output=[], expect=("auth_rejected", "db_auth")),
    "db_deadlock": dict(
        exception=("psycopg2.errors.DeadlockDetected",
                   "deadlock detected\nDETAIL:  Process 4411 waits for ShareLock on transaction 9120; "
                   "blocked by process 4398.\nHINT:  See server log for query details."),
        output=["merging staging.orders into mart.orders"], expect=("db_conflict", "deadlock")),
    "db_serialization": dict(
        exception=("psycopg2.errors.SerializationFailure",
                   "could not serialize access due to concurrent update"),
        output=[], expect=("db_conflict", "lock_or_serialization")),
    "db_mysql_deadlock": dict(
        exception=("pymysql.err.OperationalError",
                   "(1213, 'Deadlock found when trying to get lock; try restarting transaction')"),
        output=[], expect=("db_conflict", "deadlock")),
    "db_lost": dict(
        exception=("psycopg2.OperationalError",
                   "server closed the connection unexpectedly\n\tThis probably means the server "
                   "terminated abnormally\n\tbefore or while processing the request."),
        output=["loading 120000 rows"], expect=("connection_lost", "db_lost")),
    "db_privilege": dict(
        exception=("psycopg2.errors.InsufficientPrivilege", "permission denied for table orders"),
        output=[], expect=("permission_denied", "db_privilege")),
    "db_missing_table": dict(
        exception=("psycopg2.errors.UndefinedTable", "relation \"staging.orders_20260301\" does not exist\n"
                   "LINE 1: SELECT count(*) FROM staging.orders_20260301"),
        output=[], expect=("source_missing", "db_object")),
    # --- S3-compatible storage
    "s3_slowdown_boto": dict(
        exception=("botocore.exceptions.ClientError",
                   "An error occurred (SlowDown) when calling the PutObject operation (reached max "
                   "retries: 4): Please reduce your request rate."),
        output=["uploading part-00017.parquet"], expect=("s3_slowdown", "throttled_503")),
    "s3_503_boto": dict(
        exception=("botocore.exceptions.ClientError",
                   "An error occurred (503) when calling the HeadObject operation (reached max retries: 4): "
                   "Service Unavailable"),
        output=[], expect=("s3_slowdown", "throttled_503")),
    "s3_slowdown_pyarrow": dict(
        exception=("OSError", "When uploading part for key 'sales/orders/part-0.parquet' in bucket 'lake': "
                   "AWS Error SLOW_DOWN during UploadPart operation: Please reduce your request rate."),
        output=[], expect=("s3_slowdown", "throttled_503")),
    "s3_expired": dict(
        exception=("botocore.exceptions.ClientError",
                   "An error occurred (ExpiredToken) when calling the ListObjectsV2 operation: "
                   "The provided token has expired."),
        output=[], expect=("auth_expired", "storage_token_expired")),
    "s3_access_denied": dict(
        exception=("botocore.exceptions.ClientError",
                   "An error occurred (AccessDenied) when calling the PutObject operation: Access Denied"),
        output=[], expect=("permission_denied", "storage_denied")),
    "s3_no_such_key": dict(
        exception=("botocore.errorfactory.NoSuchKey",
                   "An error occurred (NoSuchKey) when calling the GetObject operation: "
                   "The specified key does not exist."),
        output=[], expect=("source_missing", "object_missing")),
    "s3_endpoint": dict(
        exception=("botocore.exceptions.EndpointConnectionError",
                   "Could not connect to the endpoint URL: \"http://minio.internal.test:9000/lake/x\""),
        output=[], expect=("service_unreachable", "storage_endpoint")),
    "s3_bad_key": dict(
        exception=("botocore.exceptions.ClientError",
                   "An error occurred (InvalidAccessKeyId) when calling the ListBuckets operation: "
                   "The AWS Access Key Id you provided does not exist in our records."),
        output=[], expect=("auth_rejected", "storage_credentials")),
    # --- Iceberg REST catalog from Python (PyIceberg)
    "iceberg_commit_conflict": dict(
        exception=("pyiceberg.exceptions.CommitFailedException",
                   "Requirement failed: branch main has changed: expected id 4118 != 4121"),
        output=[], expect=("commit_conflict", "commit_failed")),
    "iceberg_token_expired": dict(
        exception=("pyiceberg.exceptions.AuthorizationExpiredError", "Credentials have timed out"),
        output=[], expect=("auth_expired", "rest_419")),
    "iceberg_401": dict(
        exception=("pyiceberg.exceptions.UnauthorizedError", "Not authorized: invalid or missing token"),
        output=[], expect=("auth_rejected", "rest_401")),
    "iceberg_403": dict(
        exception=("pyiceberg.exceptions.ForbiddenError", "Forbidden: principal cannot write sales.orders"),
        output=[], expect=("permission_denied", "forbidden")),
    "iceberg_429": dict(
        exception=("pyiceberg.exceptions.TooManyRequestsError", "Slow down"),
        output=[], expect=("catalog_throttled", "rest_429")),
    "iceberg_503": dict(
        exception=("pyiceberg.exceptions.ServiceUnavailableError", "Service unavailable"),
        output=[], expect=("commit_state_unknown", "rest_outcome_unknown")),
    "iceberg_no_table": dict(
        exception=("pyiceberg.exceptions.NoSuchTableError", "Table does not exist: sales.orders"),
        output=[], expect=("source_missing", "catalog_object")),
    "iceberg_oauth": dict(
        exception=("pyiceberg.exceptions.OAuthError", "invalid_client: Invalid client or Invalid client credentials"),
        output=[], expect=("auth_rejected", "rest_401")),
    # --- Python import and dependency errors
    "import_missing": dict(
        exception=("ModuleNotFoundError", "No module named 'great_expectations'"),
        output=[], expect=("dependency_missing", "python_import")),
    "import_name": dict(
        exception=("ImportError", "cannot import name 'soft_unicode' from 'markupsafe' (/home/airflow/.local/lib/python3.12/site-packages/markupsafe/__init__.py)"),
        output=[], expect=("dependency_missing", "python_import")),
    "import_in_bash": dict(
        exception=(BASH[0], BASH[1].format(1)),
        output=["Traceback (most recent call last):", "  File \"/opt/jobs/clean.py\", line 3, in <module>",
                "    import pandas as pd", "ModuleNotFoundError: No module named 'pandas'"],
        expect=("dependency_missing", "python_import")),
    "import_shared_lib": dict(
        exception=("ImportError", "libpq.so.5: cannot open shared object file: No such file or directory"),
        output=[], expect=("dependency_missing", "python_import")),
    # --- data checks, freshness and lag
    "check_sql": dict(
        exception=(AF, "Test failed.\nQuery:\nSELECT count(*) FROM mart.orders WHERE order_id IS NULL\nResults:\n(14,)"),
        output=[], expect=("validation_failed", "check_failed")),
    "check_value": dict(
        exception=(AF, "Test failed.\nPass value:\n100000\nTolerance:\n5%\nQuery:\nSELECT count(*) FROM mart.orders\nResults:\n[81220]"),
        output=[], expect=("validation_failed", "check_failed")),
    "check_expectations": dict(
        exception=("great_expectations.exceptions.GreatExpectationsError",
                   "Validation failed for suite orders.warning: 2 of 14 expectations failed"),
        output=[], expect=("validation_failed", "check_failed")),
    "check_dbt_bash": dict(
        exception=(BASH[0], BASH[1].format(1)),
        output=["Completed with 1 error and 0 warnings:", "Failure in test not_null_orders_order_id (models/orders.yml)",
                "  Got 3 results, configured to fail if != 0"],
        expect=("validation_failed", "check_failed")),
    "check_row_count": dict(
        exception=("RuntimeError", "Row count mismatch: source 10000, target 8421"),
        output=[], expect=("validation_failed", "check_failed")),
    "lag_consumer": dict(
        exception=(AF, "Consumer lag 54000 is above threshold 10000 on topic orders"),
        output=[], expect=("freshness_not_met", "stale_data")),
    "fresh_sql": dict(
        exception=(AF, "data is stale: max(updated_at)=2026-03-02 03:00 is older than 6 hours"),
        output=[], expect=("freshness_not_met", "stale_data")),
    "fresh_partition": dict(
        exception=("FreshnessError", "latest partition is older than 2h: dt=2026-03-01"),
        output=[], expect=("freshness_not_met", "stale_data")),
    # --- deadlines (execution_timeout)
    "timeout_silent": dict(
        exception=("airflow.sdk.exceptions.AirflowTaskTimeout", "Timeout, PID: 8841"),
        output=[[2, "starting export"], [3, "connected"]], duration=1800,
        expect=("timeout_hung", "silent")),
    "timeout_progressing": dict(
        exception=("airflow.sdk.exceptions.AirflowTaskTimeout", "Timeout, PID: 8841"),
        output=[[2, "starting export"], [900, "exported 90000 rows"], [1790, "exported 180000 rows"]],
        duration=1800, expect=("timeout_slow", "progressing")),
    "timeout_no_output": dict(
        exception=("airflow.sdk.exceptions.AirflowTaskTimeout", "Timeout, PID: 8841"),
        output=[], duration=1800, expect=("task_timeout", "deadline")),
    # --- not recognised: kept to measure the unknown ratio honestly
    "unknown_assert": dict(
        exception=("RuntimeError", "Reconciliation difference 0.07 exceeds tolerance 0.05"),
        output=[], expect=("unknown", None)),
    "unknown_keyerror": dict(
        exception=("KeyError", "'order_id'"), output=[], expect=("unknown", None)),
    "unknown_value": dict(
        exception=("ValueError", "could not convert string to float: 'N/A'"),
        output=[], expect=("unknown", None)),
    "unknown_bash": dict(
        exception=(BASH[0], BASH[1].format(2)),
        output=["usage: export.sh [-d DATE] [-o OUT]", "export.sh: error: unrecognized arguments: --full"],
        expect=("unknown", None)),
}


def log(sample: dict, dag: str = "small_team", task: str = "task") -> str:
    """Return the task log of a sample, one JSON record per line, as Airflow 3 writes it."""
    import datetime
    base = datetime.datetime.fromisoformat(T0)

    def ts(seconds: float) -> str:
        return (base + datetime.timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")

    ident = {"try_number": 1, "map_index": -1, "dag_id": dag, "run_id": "scheduled__2026-03-02T00:00:00+00:00"}
    recs = [{"timestamp": ts(0), "level": "info", "event": "::group::Pre Execute", **ident, "logger": "task"},
            {"timestamp": ts(0.5), "level": "info", "event": "::endgroup::", **ident, "logger": "task"}]
    t, last = 0.5, 0.5
    for item in sample.get("output") or []:
        at, text = (item if isinstance(item, list) else (t + 1, item))
        recs.append({"timestamp": ts(at), "level": "info", "event": text, **ident, "logger": "task.stdout"})
        t = last = at
    end = sample.get("duration") or last + 1
    etype, evalue = sample["exception"]
    recs.append({"timestamp": ts(end), "level": "error", "event": "Task failed with exception",
                 "error_detail": [{"exc_type": etype, "exc_value": evalue, "exc_notes": [],
                                   "syntax_error": None, "is_cause": False, "frames": []}],
                 **ident, "logger": "task"})
    return "\n".join(json.dumps(r) for r in recs) + "\n"
