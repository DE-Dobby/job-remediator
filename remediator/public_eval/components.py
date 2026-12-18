"""Exception catalogs of the open-source components a batch pipeline runs on, beyond
Spark, Iceberg, Airflow, Hadoop, Kubernetes and Python (catalog.py).

Each entry maps a name a component documents (an S3 error code, a SQLSTATE, a MySQL error
number, an OAuth error, an exception class, an HTTP status) to the remediator's error type
and to an answer to "does a plain re-run help": `as_is`, `with_change`, `no`, `depends`.
Written by hand from each component's documentation and, where the source was fetched
(SeaweedFS's S3 error table), from the source at the pinned version; nothing is copied
prose. Every entry is `agent-judged` until a second reader has seen it. Rules that keep it
safe:

  * `as_is` only where the request was refused before it ran (a throttle, a refused
    connection, a token that expired, a lock that was not granted);
  * a connection that broke or timed out after it was made, and every 5xx whose request may
    have run, is `depends` and ends in a human's hands (error type connection_lost or
    unknown);
  * a 4xx the client caused (a bad request, a missing permission) is `no`;
  * where unsure the entry is `depends` with low confidence and provenance `needs-evidence`.

The output is catalog_components.csv, the same columns as catalog_map.csv plus `version`
(the version of the component the entry is pinned to) and the page that documents it.
Run `python -m remediator.public_eval.components > catalog_components.csv` (with the
SeaweedFS error table in $DATA/projects/seaweedfs/ when it is there).
"""
from __future__ import annotations

import csv
import io
import os
import re
import sys

# ------------------------------------------------------------------ pages (all fetched once)
U = {
    "s3": "https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html",
    "sw": "https://github.com/seaweedfs/seaweedfs/blob/4.54/weed/s3api/s3err/s3api_errors.go",
    "sw_wiki": "https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API",
    "pg": "https://www.postgresql.org/docs/16/errcodes-appendix.html",
    "pg_ser": "https://www.postgresql.org/docs/16/mvcc-serialization-failure-handling.html",
    "pg_conn": "https://www.postgresql.org/docs/16/runtime-config-connection.html",
    "psycopg": "https://www.psycopg.org/psycopg3/docs/api/errors.html",
    "mysql_srv": "https://docs.starrocks.io/docs/sql-reference/sql-statements/",
    "oauth": "https://datatracker.ietf.org/doc/html/rfc6749",
    "kc": "https://www.keycloak.org/docs/latest/server_admin/",
    "rest": "https://iceberg.apache.org/rest-catalog-spec/",
    "ice_rs": "https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/error.rs",
    "opendal": "https://docs.rs/opendal/latest/opendal/enum.ErrorKind.html",
    "boto": "https://boto3.amazonaws.com/v1/documentation/api/latest/guide/error-handling.html",
    "boto_retry": "https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html",
    "req": "https://requests.readthedocs.io/en/latest/api/",
    "urllib3": "https://urllib3.readthedocs.io/en/stable/reference/urllib3.exceptions.html",
    "paramiko": "https://docs.paramiko.org/en/stable/api/ssh_exception.html",
    "sdk2": "https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/retry-strategy.html",
    "arrow_fs": "https://arrow.apache.org/docs/python/filesystems.html",
    "s3fs": "https://s3fs.readthedocs.io/en/latest/",
    "s3a": "https://hadoop.apache.org/docs/r3.4.2/hadoop-aws/tools/hadoop-aws/troubleshooting_s3a.html",
    "s3a_retry": "https://raw.githubusercontent.com/apache/hadoop/rel/release-3.4.2/hadoop-tools/hadoop-aws/src/main/java/org/apache/hadoop/fs/s3a/S3ARetryPolicy.java",
    "docker": "https://docs.docker.com/reference/cli/docker/container/run/",
    "standalone": "https://spark.apache.org/docs/4.1.4/spark-standalone.html",
    "operator": "https://github.com/kubeflow/spark-operator/blob/master/api/v1beta2/sparkapplication_types.go",
    "k8s_pod": "https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/",
    "k8s_evict": "https://kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/",
    "polaris": "https://polaris.apache.org/releases/1.9.1/",
    "polaris_db": "https://polaris.apache.org/releases/1.9.1/metastores/",
    "af_ssh": "https://airflow.apache.org/docs/apache-airflow-providers-ssh/stable/index.html",
    "af_pg": "https://airflow.apache.org/docs/apache-airflow-providers-postgres/stable/index.html",
    "af_aws": "https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/index.html",
    "af_exc": "https://github.com/apache/airflow/blob/3.1.0/airflow-core/src/airflow/exceptions.py",
    "sqla": "https://docs.sqlalchemy.org/en/20/errors.html",
    "nginx_up": "https://nginx.org/en/docs/http/ngx_http_upstream_module.html",
    "nginx_proxy": "https://nginx.org/en/docs/http/ngx_http_proxy_module.html",
    "o2p": "https://oauth2-proxy.github.io/oauth2-proxy/",
    "fastapi": "https://fastapi.tiangolo.com/tutorial/handling-errors/",
    "prom": "https://prometheus.io/docs/prometheus/latest/storage/",
    "grafana": "https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/",
    "vector": "https://vector.dev/docs/administration/monitoring/",
    "superset": "https://superset.apache.org/docs/configuration/configuring-superset/",
    "paimon": "https://paimon.apache.org/docs/master/",
    "lance": "https://lance.org/",
}

# component -> the version the entries are pinned to
V = {
    "seaweedfs-s3": "4.54", "aws-s3-codes": "s3-api", "polaris-rest": "1.9.1",
    "starrocks-mysql": "4.1.8", "postgresql-sqlstate": "16.4", "psycopg": "3.3.10",
    "keycloak-oidc": "26.8.2", "iceberg-rest-spec": "1.12.0", "iceberg-rust": "0.11.0",
    "opendal": "unpinned", "boto3-botocore": "1.44.23", "requests-urllib3": "2.34.2",
    "paramiko": "unpinned", "aws-sdk-v2": "2.54.17", "pyarrow-fs": "26.0.1", "s3fs": "unpinned",
    "s3a": "3.4.2", "docker": "29.10.1", "spark-standalone": "4.1.4",
    "spark-operator": "unpinned", "airflow-providers": "3.4.1", "pymysql": "1.2.4",
    "sqlalchemy": "2.1.10", "nginx": "1.27.3", "oauth2-proxy": "7.12.0",
    "fastapi-uvicorn": "0.168.0", "prometheus": "3.5.0", "grafana": "13.3.3",
    "vector": "0.62.0", "superset": "6.1.0", "paimon": "unpinned", "lance": "unpinned",
    "kubernetes-runtime": "1.33",
}

R, W, N, D = "as_is", "with_change", "no", "depends"      # the re-run answers
H, M, L = "high", "medium", "low"

# (component, id, our_type, rerun, confidence, page, why). our_type '' = no kind in the taxonomy
E: list[tuple] = []


def add(comp, ident, typ, rerun, conf, page, why):
    E.append((comp, ident, typ, rerun, conf, page, why))


# ------------------------------------------------------------------ S3 codes as an S3 client sees them
S3 = "aws-s3-codes"
for ident, typ, rr, conf, why in (
    ("SlowDown", "s3_slowdown", R, H, "refused before it ran: wait, then go again at a lower rate"),
    ("ServiceUnavailable", "s3_slowdown", R, M, "503: the service did not take the request; a wait helps"),
    ("InternalError", "connection_lost", D, M, "500: the request may or may not have run"),
    ("RequestTimeout", "connection_lost", D, M, "the connection was idle too long mid-request: it may have run"),
    ("ExpiredToken", "auth_expired", R, H, "a new attempt gets a new token; once"),
    ("InvalidAccessKeyId", "auth_rejected", N, H, "the key is unknown to the service: a configuration to fix"),
    ("SignatureDoesNotMatch", "auth_rejected", N, H, "wrong secret, region or clock: a configuration to fix"),
    ("AccessDenied", "permission_denied", N, H, "the policy does not allow it"),
    ("RequestTimeTooSkewed", "", N, H, "the client's clock is off: fix the clock, not the job"),
    ("NoSuchBucket", "source_missing", D, M, "wrong name or not yet created"),
    ("NoSuchKey", "source_missing", D, M, "a typo or a late writer look the same"),
    ("NoSuchUpload", "", D, M, "the multipart upload is gone: it was aborted or expired"),
    ("BadDigest", "connection_lost", D, M, "the bytes arrived changed: do not trust a retried write blindly"),
    ("IncompleteBody", "connection_lost", D, M, "the body ended early: the write may be partial"),
    ("EntityTooLarge", "", N, H, "the object is over the limit: change the part size"),
    ("PreconditionFailed", "commit_conflict", D, M, "a conditional write lost: read the object first"),
    ("NotImplemented", "", N, H, "the service does not offer this call: change the client or the call"),
    ("BucketAlreadyExists", "", N, H, "the name is taken"),
    ("InvalidArgument", "", N, H, "the request is wrong; the same request fails the same way"),
):
    add(S3, ident, typ, rr, conf, U["s3"], why)

# ------------------------------------------------------------------ SeaweedFS: the codes of its own table
SW = "seaweedfs-s3"
SW_SPECIAL = {                 # code -> (type, rerun, confidence, why)
    "SlowDown": ("s3_slowdown", R, H, "its 503: the request is refused before it ran"),
    "ServiceUnavailable": ("s3_slowdown", R, H, "its 503: no volume or filer ready; wait"),
    "InternalError": ("connection_lost", D, M, "its 500: a filer or volume error; the write may have run"),
    "ClientDisconnected": ("connection_lost", D, M, "status 499: the client went away mid-request"),
    "IncompleteBody": ("connection_lost", D, M, "the body ended early"),
    "ExpiredToken": ("auth_expired", R, H, "the token's time has passed; once"),
    "InvalidAccessKeyId": ("auth_rejected", N, H, "unknown key: configuration"),
    "SignatureDoesNotMatch": ("auth_rejected", N, H, "wrong secret, region or clock"),
    "AccessDenied": ("permission_denied", N, H, "identity or policy refuses it"),
    "RequestTimeTooSkewed": ("", N, H, "clock skew: fix the clock"),
    "NoSuchBucket": ("source_missing", D, M, "wrong name or not created yet"),
    "NoSuchKey": ("source_missing", D, M, "a typo or a late writer look the same"),
    "NoSuchUpload": ("", D, M, "the multipart upload is gone"),
    "PreconditionFailed": ("commit_conflict", D, M, "a conditional write lost: read the object first"),
    "ConditionalRequestConflict": ("commit_conflict", D, M, "a concurrent conditional write: read first"),
    "BadDigest": ("connection_lost", D, M, "the bytes arrived changed"),
    "XAmzContentSHA256Mismatch": ("connection_lost", D, M, "the payload hash does not match: the bytes changed in transit"),
    "NotImplemented": ("", N, H, "a call this version does not offer"),
}


def _seaweed(path: str | None) -> list[tuple[str, int | None]]:
    """The distinct (code, HTTP status) pairs of SeaweedFS's s3err table."""
    if not path or not os.path.exists(path):
        return []
    text = open(path, encoding="utf-8").read()
    out: dict[str, int | None] = {}
    for m in re.finditer(r'Code:\s+"([A-Za-z]+)"[^}]*?HTTPStatusCode:\s+([\w.]+)', text, re.S):
        code, st = m.group(1), m.group(2)
        status = {"http.StatusServiceUnavailable": 503, "http.StatusInternalServerError": 500,
                  "http.StatusForbidden": 403, "http.StatusNotFound": 404,
                  "http.StatusConflict": 409, "http.StatusBadRequest": 400}.get(st)
        out.setdefault(code, status)
    return sorted(out.items())


# ------------------------------------------------------------------ Polaris (Iceberg REST server)
P = "polaris-rest"
for ident, typ, rr, conf, why in (
    ("HTTP 401 NotAuthorizedException", "auth_rejected", D, M, "the token is missing, expired or wrong: refresh or fix, then once"),
    ("HTTP 403 ForbiddenException", "permission_denied", N, H, "the principal's role lacks the privilege"),
    ("HTTP 404 NoSuchTableException", "source_missing", D, M, "wrong name, or the table is not there yet"),
    ("HTTP 404 NoSuchNamespaceException", "source_missing", D, M, "wrong name, or not created yet"),
    ("HTTP 409 CommitFailedException", "commit_conflict", R, M, "a writer won: read the table's new state; wait, then re-run"),
    ("HTTP 409 AlreadyExistsException", "", N, H, "the object exists: look before creating"),
    ("HTTP 422 UnprocessableEntityException", "", N, H, "the request is not valid: the same request fails the same way"),
    ("HTTP 500 CommitStateUnknownException", "commit_state_unknown", N, H, "the commit may have landed: compare snapshots, do not re-run"),
    ("HTTP 502 or 504 on a commit", "commit_state_unknown", N, M, "the answer may have been lost after the commit: compare snapshots"),
    ("HTTP 503 ServiceUnavailableException", "catalog_unavailable", R, M, "the server did not take the request (reads); on a commit the answer may be lost"),
    ("HTTP 429 too many requests", "catalog_throttled", R, M, "refused before it ran: wait"),
    ("OAuth invalid_client", "auth_rejected", N, H, "the client id or secret is wrong"),
    ("OAuth invalid_grant", "auth_rejected", D, M, "the grant is expired or revoked: get a new one, then once"),
    ("OAuth invalid_scope", "auth_rejected", N, H, "the scope is not allowed for this client"),
    ("OAuth unauthorized_client", "auth_rejected", N, H, "this client may not use this grant type"),
    ("credential vending: STS AssumeRole AccessDenied", "permission_denied", N, M, "the role's trust or the catalog's storage config is wrong"),
    ("credential vending: STS ExpiredToken", "auth_expired", R, M, "ask the catalog for new credentials; once"),
    ("persistence: PostgreSQL connection failure", "service_unreachable", D, M, "the catalog's own database is down: a commit in flight may be lost"),
):
    add(P, ident, typ, rr, conf, U["polaris"] if "HTTP" not in ident else U["rest"], why)

# ------------------------------------------------------------------ Iceberg REST spec and iceberg-rust
I = "iceberg-rest-spec"
for code, name, typ, rr, conf, why in (
    (400, "BadRequestException", "", N, H, "the request is malformed"),
    (401, "NotAuthorizedException", "auth_rejected", D, M, "the credentials are missing, wrong or expired"),
    (403, "ForbiddenException", "permission_denied", N, H, "authenticated, not allowed"),
    (404, "NoSuchTableException / NoSuchNamespaceException", "source_missing", D, M, "wrong name, or late"),
    (406, "unsupported operation", "", N, H, "the server does not offer this call"),
    (409, "AlreadyExists / CommitFailed", "commit_conflict", D, M, "a conflict: read the new state first"),
    (419, "authentication timeout", "auth_expired", R, M, "the token expired; a new one, once"),
    (422, "UnprocessableEntity", "", N, H, "the request is not valid"),
    (429, "too many requests", "catalog_throttled", R, M, "refused before it ran: wait"),
    (500, "server error", "commit_state_unknown", N, M, "on a commit the outcome is unknown: compare snapshots"),
    (502, "bad gateway", "commit_state_unknown", N, M, "on a commit the outcome is unknown"),
    (503, "service unavailable", "catalog_unavailable", D, M, "reads can wait; a commit's answer may be lost"),
    (504, "gateway timeout", "commit_state_unknown", N, M, "on a commit the outcome is unknown"),
):
    add(I, f"HTTP {code} {name}", typ, rr, conf, U["rest"], why)
RS = "iceberg-rust"
for ident, typ, rr, conf, why in (
    ("CatalogCommitConflicts", "commit_conflict", R, H, "documented as the retryable commit conflict: reload, then try again"),
    ("PreconditionFailed", "", N, M, "a precondition of the request does not hold"),
    ("DataInvalid", "data_format", N, H, "the data or metadata is not valid: the same input fails the same way"),
    ("FeatureUnsupported", "", N, H, "this version does not do it"),
    ("NamespaceNotFound", "source_missing", D, M, "wrong name or late"),
    ("TableNotFound", "source_missing", D, M, "wrong name or late"),
    ("NamespaceAlreadyExists", "", N, H, "it exists"),
    ("TableAlreadyExists", "", N, H, "it exists"),
    ("Unexpected", "", D, M, "a catch-all that carries a source error: judge by the cause; a write may have run"),
):
    add(RS, ident, typ, rr, conf, U["ice_rs"], why)
OD = "opendal"
for ident, typ, rr, conf, why in (
    ("ErrorKind::NotFound", "source_missing", D, M, "absent: wrong path or late"),
    ("ErrorKind::PermissionDenied", "permission_denied", N, H, "the credentials are not allowed"),
    ("ErrorKind::RateLimited", "s3_slowdown", R, M, "refused: wait; the error marks itself temporary"),
    ("ErrorKind::Unexpected", "", D, M, "unknown: judge by the cause"),
    ("ErrorKind::ConditionNotMatch", "commit_conflict", D, M, "a conditional write lost"),
    ("ErrorKind::ConfigInvalid", "", N, H, "the configuration is wrong"),
    ("ErrorKind::Unsupported", "", N, H, "the service does not do it"),
    ("ErrorKind::AlreadyExists", "", N, H, "exists"),
    ("ErrorKind::IsADirectory", "", N, H, "a path mix-up"),
    ("ErrorKind::NotADirectory", "", N, H, "a path mix-up"),
    ("ErrorKind::RangeNotSatisfied", "", N, H, "the range is outside the object"),
):
    add(OD, ident, typ, rr, conf, U["opendal"], why)

# ------------------------------------------------------------------ StarRocks over the MySQL protocol (PyMySQL)
S = "starrocks-mysql"
for ident, typ, rr, conf, why in (
    ("MySQL 1045 access denied", "auth_rejected", N, H, "wrong user or password"),
    ("MySQL 1044 / 1142 / 1227 privilege", "permission_denied", N, H, "the user lacks the privilege"),
    ("MySQL 1064 syntax error", "non_resource", N, H, "the statement is wrong"),
    ("MySQL 1105 unknown error", "", D, L, "StarRocks reports many different failures with it: the message decides"),
    ("MySQL 1146 table does not exist", "source_missing", D, M, "wrong name, or the table is not there yet"),
    ("MySQL 1040 too many connections", "service_unreachable", R, M, "refused before any work: wait"),
    ("MySQL 1205 lock wait timeout", "", D, M, "the statement may have partly run: look first"),
    ("MySQL 1213 deadlock", "commit_conflict", D, L, "a transaction was rolled back: read the state, then try again"),
    ("MySQL 1317 query interrupted", "", D, M, "killed or timed out: by whom decides"),
    ("MySQL 2003 cannot connect", "service_unreachable", R, H, "nothing listened: nothing ran"),
    ("MySQL 2006 server has gone away", "connection_lost", D, M, "the connection died; the last statement may have run"),
    ("MySQL 2013 lost connection during query", "connection_lost", D, M, "the query may have run on the backend"),
    ("StarRocks query exceeded the time limit", "", D, M, "raise query_timeout only after the plan is checked"),
    ("StarRocks memory limit exceeded for the query", "", D, M, "raise query_mem_limit or shrink the query: the plan decides"),
    ("StarRocks no backend alive", "service_unreachable", D, M, "no BE can run it; a load in flight may not have run"),
    ("StarRocks table not found in the external catalog", "source_missing", D, M, "the Iceberg catalog does not show it yet or the name is wrong"),
    ("StarRocks external catalog connection failure", "catalog_unavailable", D, M, "its Iceberg catalog does not answer: reads can wait"),
):
    add(S, ident, typ, rr, conf, U["mysql_srv"], why)
PM = "pymysql"
for ident, typ, rr, conf, why in (
    ("pymysql.err.OperationalError", "", D, M, "carries a MySQL number: read the number"),
    ("pymysql.err.ProgrammingError", "non_resource", N, H, "the statement or the object is wrong"),
    ("pymysql.err.IntegrityError", "", N, H, "the data breaks a constraint"),
    ("pymysql.err.InterfaceError", "connection_lost", D, M, "the connection object is unusable"),
    ("pymysql.err.DataError", "data_format", N, H, "a value does not fit"),
    ("pymysql.err.InternalError", "", D, L, "a server-side error: judge by the number"),
):
    add(PM, ident, typ, rr, conf, U["mysql_srv"], why)

# ------------------------------------------------------------------ PostgreSQL SQLSTATEs (Airflow metadata, Polaris persistence)
PG = "postgresql-sqlstate"
for st, name, typ, rr, conf, why in (
    ("40001", "serialization_failure", "commit_conflict", R, H, "the documented answer is to run the whole transaction again"),
    ("40P01", "deadlock_detected", "commit_conflict", R, H, "the transaction was rolled back: run it again"),
    ("55P03", "lock_not_available", "", D, M, "a lock was not granted: nothing ran; look at who holds it"),
    ("57014", "query_canceled", "", D, M, "a statement timeout or a cancel: the plan or the setting decides"),
    ("57P01", "admin_shutdown", "connection_lost", D, M, "the server was told to stop mid-transaction"),
    ("57P02", "crash_shutdown", "connection_lost", D, M, "the server crashed: the transaction did not commit, other work may have"),
    ("57P03", "cannot_connect_now", "service_unreachable", R, H, "the server is starting: nothing ran"),
    ("53300", "too_many_connections", "service_unreachable", R, H, "refused before any work"),
    ("53100", "disk_full", "", D, M, "the server's disk: fix the server, then re-run"),
    ("53200", "out_of_memory", "", D, M, "the server ran out of memory: look at the query"),
    ("08001", "sqlclient_unable_to_establish_sqlconnection", "service_unreachable", R, H, "no connection was made"),
    ("08006", "connection_failure", "connection_lost", D, M, "the connection broke: the last statement may have run"),
    ("08003", "connection_does_not_exist", "connection_lost", D, M, "the connection is gone"),
    ("28P01", "invalid_password", "auth_rejected", N, H, "wrong password"),
    ("28000", "invalid_authorization_specification", "auth_rejected", N, H, "the role may not connect"),
    ("42501", "insufficient_privilege", "permission_denied", N, H, "the role lacks the privilege"),
    ("42P01", "undefined_table", "source_missing", D, M, "a typo or a table that is not created yet"),
    ("42601", "syntax_error", "non_resource", N, H, "the statement is wrong"),
    ("23505", "unique_violation", "", N, H, "the row exists: look before inserting"),
    ("23503", "foreign_key_violation", "", N, H, "the data breaks a reference"),
    ("22P02", "invalid_text_representation", "data_format", N, H, "a value does not fit its type"),
    ("25P02", "in_failed_sql_transaction", "", N, H, "an earlier statement failed: read that one"),
    ("XX000", "internal_error", "", D, L, "a server bug or a damaged file: a human looks"),
):
    add(PG, f"{st} {name}", typ, rr, conf, U["pg"], why)
PS = "psycopg"
for ident, typ, rr, conf, why in (
    ("psycopg.errors.SerializationFailure", "commit_conflict", R, H, "run the transaction again"),
    ("psycopg.errors.DeadlockDetected", "commit_conflict", R, H, "run the transaction again"),
    ("psycopg.OperationalError", "connection_lost", D, M, "a connection error or a server one: read the SQLSTATE"),
    ("psycopg.InterfaceError", "connection_lost", D, M, "the connection is closed or unusable"),
    ("psycopg.errors.QueryCanceled", "", D, M, "timeout or cancel"),
    ("psycopg.errors.UndefinedTable", "source_missing", D, M, "a typo or a table not created yet"),
    ("psycopg.errors.InsufficientPrivilege", "permission_denied", N, H, "the role lacks the privilege"),
    ("psycopg.errors.UniqueViolation", "", N, H, "the row exists"),
    ("psycopg2.OperationalError", "connection_lost", D, M, "a connection or server error: read the message"),
    ("psycopg2.errors.SerializationFailure", "commit_conflict", R, H, "run the transaction again"),
):
    add(PS, ident, typ, rr, conf, U["psycopg"], why)
SA = "sqlalchemy"
for ident, typ, rr, conf, why in (
    ("sqlalchemy.exc.OperationalError", "connection_lost", D, M, "wraps the driver's connection or server error"),
    ("sqlalchemy.exc.DBAPIError", "", D, M, "wraps a driver error: read the cause"),
    ("sqlalchemy.exc.TimeoutError", "service_unreachable", D, M, "no connection from the pool in time: nothing ran"),
    ("sqlalchemy.exc.IntegrityError", "", N, H, "the data breaks a constraint"),
    ("sqlalchemy.exc.ProgrammingError", "non_resource", N, H, "the statement is wrong"),
    ("sqlalchemy.exc.NoSuchTableError", "source_missing", D, M, "reflection found no table"),
    ("sqlalchemy.exc.InvalidRequestError", "", N, M, "the code uses the API wrongly"),
    ("sqlalchemy.exc.PendingRollbackError", "", N, H, "an earlier error left the session unusable"),
):
    add(SA, ident, typ, rr, conf, U["sqla"], why)

# ------------------------------------------------------------------ Keycloak (OIDC errors as a client sees them)
K = "keycloak-oidc"
for ident, typ, rr, conf, why, page in (
    ("invalid_grant: Token is not active", "auth_expired", R, M, "the refresh or access token is expired: get a new one, once", U["oauth"]),
    ("invalid_grant: Session not active", "auth_rejected", D, M, "the SSO session ended: log in again", U["kc"]),
    ("invalid_grant: Invalid refresh token", "auth_rejected", D, M, "the refresh token was used, revoked or rotated", U["oauth"]),
    ("invalid_client", "auth_rejected", N, H, "the client id or secret is wrong", U["oauth"]),
    ("invalid_request", "", N, H, "the request is malformed", U["oauth"]),
    ("unauthorized_client", "auth_rejected", N, H, "this client may not use this flow", U["oauth"]),
    ("access_denied", "permission_denied", N, H, "the user or client was refused", U["oauth"]),
    ("invalid_scope", "auth_rejected", N, H, "the scope is not allowed", U["oauth"]),
    ("unsupported_grant_type", "", N, H, "the realm does not enable the flow", U["oauth"]),
    ("HTTP 401 with WWW-Authenticate invalid_token", "auth_expired", D, M, "expired or invalid bearer token: refresh once, then a human", U["oauth"]),
    ("Account disabled", "permission_denied", N, H, "the user is disabled in the realm", U["kc"]),
    ("HTTP 503 from Keycloak", "service_unreachable", D, M, "the login server is down or starting: nothing was authorised", U["kc"]),
):
    add(K, ident, typ, rr, conf, page, why)

# ------------------------------------------------------------------ client libraries
B = "boto3-botocore"
for ident, typ, rr, conf, why in (
    ("botocore.exceptions.ClientError", "", D, M, "carries an S3 or STS code: read the code"),
    ("botocore.exceptions.EndpointConnectionError", "service_unreachable", R, H, "nothing was reached: nothing ran"),
    ("botocore.exceptions.ConnectTimeoutError", "service_unreachable", R, H, "no connection was made"),
    ("botocore.exceptions.ReadTimeoutError", "connection_lost", D, M, "the request was sent: a write may have run"),
    ("botocore.exceptions.ConnectionClosedError", "connection_lost", D, M, "the connection closed mid-request"),
    ("botocore.exceptions.NoCredentialsError", "auth_rejected", N, H, "no credentials found: configuration"),
    ("botocore.exceptions.TokenRetrievalError", "auth_expired", D, M, "the token provider failed: once, then a human"),
    ("botocore.exceptions.ParamValidationError", "", N, H, "the call's parameters are wrong"),
    ("botocore.exceptions.ClientError: NoSuchKey", "source_missing", D, M, "typo or late"),
    ("botocore.exceptions.ClientError: SlowDown", "s3_slowdown", R, H, "retry with backoff; the SDK already retried"),
    ("botocore.exceptions.ClientError: RequestTimeTooSkewed", "", N, H, "clock skew"),
):
    add(B, ident, typ, rr, conf, U["boto"], why)
RQ = "requests-urllib3"
for ident, typ, rr, conf, why in (
    ("requests.exceptions.ConnectionError", "connection_lost", D, M, "covers refused and reset: look at the cause"),
    ("requests.exceptions.ConnectTimeout", "service_unreachable", R, H, "no connection was made: nothing ran"),
    ("requests.exceptions.ReadTimeout", "http_read_timeout", D, M, "the request was sent: a non-idempotent call may have run"),
    ("requests.exceptions.HTTPError", "", D, M, "carries a status: read the status"),
    ("requests.exceptions.SSLError", "", N, M, "a certificate or protocol problem: configuration"),
    ("requests.exceptions.TooManyRedirects", "", N, H, "a redirect loop: configuration"),
    ("urllib3.exceptions.MaxRetryError", "service_unreachable", D, M, "retries ran out: read the reason"),
    ("urllib3.exceptions.ProtocolError", "connection_lost", D, M, "the connection broke (RemoteDisconnected): a write may have run"),
    ("urllib3.exceptions.NameResolutionError", "host_unreachable", N, M, "the name does not resolve: a name to fix"),
    ("urllib3.exceptions.NewConnectionError", "service_unreachable", R, H, "no connection was made"),
):
    add(RQ, ident, typ, rr, conf, U["req"] if ident.startswith("requests") else U["urllib3"], why)
PK = "paramiko"
for ident, typ, rr, conf, why in (
    ("paramiko.ssh_exception.AuthenticationException", "auth_rejected", N, H, "the key or password is refused"),
    ("paramiko.ssh_exception.NoValidConnectionsError", "service_unreachable", R, M, "no connection was made"),
    ("paramiko.ssh_exception.SSHException", "remote_command_failed", D, M, "a protocol or session error: a command may have run"),
    ("paramiko.ssh_exception.BadHostKeyException", "", N, H, "the host key changed: a person verifies"),
    ("paramiko.ssh_exception.ChannelException", "remote_command_failed", D, M, "the channel was refused or lost"),
    ("socket.timeout (paramiko banner or command)", "connection_lost", D, M, "a remote command may have run"),
):
    add(PK, ident, typ, rr, conf, U["paramiko"], why)
SD = "aws-sdk-v2"
for ident, typ, rr, conf, why in (
    ("software.amazon.awssdk.core.exception.SdkClientException", "", D, M, "client-side failure: read the cause"),
    ("software.amazon.awssdk.core.exception.ApiCallTimeoutException", "connection_lost", D, M, "the call took too long: it may have run"),
    ("software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException", "connection_lost", D, M, "one attempt timed out: it may have run"),
    ("software.amazon.awssdk.core.exception.AbortedException", "", D, M, "the call was interrupted"),
    ("software.amazon.awssdk.services.s3.model.S3Exception", "", D, M, "carries an S3 code and status: read them"),
    ("software.amazon.awssdk.services.s3.model.NoSuchKeyException", "source_missing", D, M, "typo or late"),
    ("software.amazon.awssdk.services.s3.model.NoSuchBucketException", "source_missing", D, M, "wrong name"),
    ("software.amazon.awssdk.core.exception.RetryableException", "connection_lost", D, M, "the SDK's own retry gave up"),
    ("software.amazon.awssdk.services.s3.model.S3Exception: 503 Slow Down", "s3_slowdown", R, H, "refused before it ran"),
    ("software.amazon.awssdk.services.sts.model.StsException", "auth_rejected", D, M, "credential refresh failed: read the code"),
):
    add(SD, ident, typ, rr, conf, U["sdk2"], why)
PA = "pyarrow-fs"
for ident, typ, rr, conf, why in (
    ("OSError: AWS Error SLOW_DOWN", "s3_slowdown", R, M, "refused before it ran"),
    ("OSError: AWS Error NETWORK_CONNECTION", "connection_lost", D, M, "a connection error mid-request"),
    ("OSError: AWS Error ACCESS_DENIED", "permission_denied", N, H, "the policy refuses it"),
    ("OSError: AWS Error NO_SUCH_BUCKET", "source_missing", D, M, "wrong name"),
    ("OSError: AWS Error RESOURCE_NOT_FOUND", "source_missing", D, M, "typo or late"),
    ("OSError: AWS Error INTERNAL_FAILURE", "connection_lost", D, M, "the request may have run"),
    ("pyarrow.lib.ArrowInvalid", "data_format", N, H, "the data does not match what was asked"),
    ("pyarrow.lib.ArrowNotImplementedError", "", N, H, "an operation this version does not do"),
    ("pyarrow.lib.ArrowMemoryError", "", D, M, "the process ran out of memory: the size of the input decides"),
    ("FileNotFoundError from pyarrow.fs", "source_missing", D, M, "typo or late"),
):
    add(PA, ident, typ, rr, conf, U["arrow_fs"], why)
SF = "s3fs"
for ident, typ, rr, conf, why in (
    ("s3fs: FileNotFoundError", "source_missing", D, M, "typo, late, or a stale listing cache"),
    ("s3fs: PermissionError", "permission_denied", N, H, "the policy refuses it"),
    ("s3fs: botocore ClientError wrapped as OSError", "", D, M, "read the wrapped code"),
):
    add(SF, ident, typ, rr, conf, U["s3fs"], why)
S3A = "s3a"
for ident, typ, rr, conf, why in (
    ("AWSNoResponseException", "connection_lost", D, M, "no response: the request may have run (idempotent calls only)"),
    ("AWSApiCallTimeoutException", "connection_lost", D, M, "the call timed out: the stage decides"),
    ("NoAuthWithAWSException", "auth_rejected", N, H, "no credential provider worked"),
    ("UnknownStoreException", "source_missing", D, M, "the bucket does not exist"),
    ("RemoteFileChangedException", "", N, H, "the object changed while it was being read"),
    ("RangeNotSatisfiableEOFException", "", N, H, "the file is shorter than expected"),
    ("AWSStatus500Exception", "connection_lost", D, M, "a 500: the request may have run"),
):
    add(S3A, ident, typ, rr, conf, U["s3a_retry"] if "Exception" in ident else U["s3a"], why)

# ------------------------------------------------------------------ Docker, Spark Standalone, spark-operator, Kubernetes
DK = "docker"
for ident, typ, rr, conf, why in (
    ("exit status 125", "", N, H, "the docker daemon failed to run the container: configuration"),
    ("exit status 126", "", N, H, "the command cannot be invoked"),
    ("exit status 127", "", N, H, "the command was not found in the image"),
    ("exit status 137", "jvm_overhead", D, M, "killed by SIGKILL, often the OOM killer: the memory limit and the process decide"),
    ("exit status 139", "", N, M, "a segmentation fault: the same image fails the same way"),
    ("exit status 143", "", D, M, "SIGTERM: stopped on request: by whom decides"),
    ("manifest unknown / pull access denied", "image_pull", N, H, "the image or the registry login is wrong"),
    ("no space left on device (docker)", "disk_space", D, M, "the host's disk: free it, then re-run"),
    ("port is already allocated", "", N, M, "two services want the port: configuration"),
    ("Compose: service failed to start (unhealthy)", "", D, M, "the healthcheck decides"),
):
    add(DK, ident, typ, rr, conf, U["docker"], why)
SS = "spark-standalone"
for ident, typ, rr, conf, why in (
    ("Initial job has not accepted any resources", "hang_no_executors", D, M, "no worker has the cores or memory: capacity or the request"),
    ("Master removed our application: FAILED", "", D, M, "the master gave up on the application: read the worker logs"),
    ("All masters are unresponsive", "service_unreachable", R, M, "the driver could not register: nothing ran"),
    ("Application has been killed", "", D, M, "killed from the UI or CLI: by whom decides"),
    ("Worker lost / ExecutorLostFailure (executor exited)", "", D, M, "the worker's process may still run: check it first"),
    ("Failed to connect to master", "service_unreachable", R, H, "no connection was made"),
    ("Executor finished with state FAILED", "", D, M, "the executor's own error decides"),
):
    add(SS, ident, typ, rr, conf, U["standalone"], why)
OP = "spark-operator"
for ident, typ, rr, conf, why in (
    ("SparkApplication state SUBMISSION_FAILED", "", D, M, "the submission did not start a driver: the error decides"),
    ("SparkApplication state FAILING", "", D, M, "the driver or executors are failing: the job's own error decides"),
    ("SparkApplication state FAILED", "", D, M, "the run ended in failure: the job's own error decides"),
    ("SparkApplication state INVALIDATING", "", D, L, "the spec changed and the app is being replaced"),
    ("SparkApplication state PENDING_RERUN", "", D, L, "a rerun is queued by the operator's own policy"),
    ("SparkApplication state UNKNOWN", "", D, M, "the operator cannot tell: look at the pods"),
):
    add(OP, ident, typ, rr, conf, U["operator"], why)
KR = "kubernetes-runtime"
for ident, typ, rr, conf, why, page in (
    ("FailedAttachVolume", "", D, M, "a volume did not attach: storage decides", U["k8s_pod"]),
    ("FailedCreatePodSandBox", "", D, M, "the runtime or the network plugin failed: the node decides", U["k8s_pod"]),
    ("BackOff (container restart)", "", D, M, "a crash loop: the container's own error decides", U["k8s_pod"]),
    ("NodeHasDiskPressure", "pod_evicted", D, M, "the node is full: wait for the pressure to clear", U["k8s_evict"]),
    ("NodeHasMemoryPressure", "pod_evicted", D, M, "the node is out of memory: wait for it to clear", U["k8s_evict"]),
):
    add(KR, ident, typ, rr, conf, page, why)

# ------------------------------------------------------------------ Airflow providers
AF = "airflow-providers"
for ident, typ, rr, conf, why, page in (
    ("SSHOperator: exit status 255", "remote_command_failed", D, M, "ssh itself failed: the command may or may not have run", U["af_ssh"]),
    ("SSHOperator: command exited with a non-zero status", "remote_command_failed", D, M, "the command's own result decides", U["af_ssh"]),
    ("SSHHook: unable to authenticate", "auth_rejected", N, H, "key or password refused", U["af_ssh"]),
    ("PostgresHook: OperationalError connection refused", "service_unreachable", R, H, "no connection was made", U["af_pg"]),
    ("PostgresHook: OperationalError server closed the connection unexpectedly", "connection_lost", D, M, "the statement may have run", U["af_pg"]),
    ("S3Hook: botocore ClientError", "", D, M, "read the S3 code", U["af_aws"]),
    ("S3Hook: NoCredentialsError", "auth_rejected", N, H, "the connection has no credentials", U["af_aws"]),
    ("AirflowFailException", "", N, H, "the task asked not to be retried", U["af_exc"]),
    ("AirflowSkipException", "not_a_failure", N, H, "a control signal", U["af_exc"]),
):
    add(AF, ident, typ, rr, conf, page, why)

# ------------------------------------------------------------------ edge and observability (lighter: mostly infra, escalate)
NG = "nginx"
for ident, typ, rr, conf, why, page in (
    ("HTTP 499 client closed request", "connection_lost", D, M, "the client gave up: the upstream may still run it", U["nginx_proxy"]),
    ("HTTP 502 bad gateway", "connection_lost", D, M, "the upstream failed or sent an invalid answer: it may have run", U["nginx_up"]),
    ("HTTP 503 service unavailable", "service_unreachable", D, M, "no upstream was available", U["nginx_up"]),
    ("HTTP 504 gateway timeout", "connection_lost", D, M, "the upstream did not answer: it may have run", U["nginx_proxy"]),
    ("HTTP 413 request entity too large", "", N, H, "client_max_body_size: change the setting or the call", U["nginx_proxy"]),
    ("HTTP 429 from limit_req", "catalog_throttled", R, M, "refused before it ran: wait", U["nginx_proxy"]),
):
    add(NG, ident, typ, rr, conf, page, why)
OP2 = "oauth2-proxy"
for ident, typ, rr, conf, why in (
    ("HTTP 401 unauthorized (no session)", "auth_rejected", D, M, "log in again; a bearer token is refreshed once"),
    ("HTTP 403 forbidden (not allowed by email, group or domain)", "permission_denied", N, H, "the allow-list refuses it"),
    ("HTTP 500 internal error (session store unreachable)", "service_unreachable", D, M, "its Redis or cookie store failed"),
    ("redirect loop to the login page", "", N, M, "cookie or domain configuration"),
):
    add(OP2, ident, typ, rr, conf, U["o2p"], why)
FU = "fastapi-uvicorn"
for ident, typ, rr, conf, why in (
    ("RequestValidationError (HTTP 422)", "", N, H, "the request does not match the schema"),
    ("HTTPException 5xx", "", D, M, "the handler's own error decides"),
    ("Uvicorn: address already in use", "", N, M, "two processes want the port"),
    ("Uvicorn: Invalid HTTP request received", "", N, M, "a client sent something that is not HTTP"),
    ("Starlette ClientDisconnect", "connection_lost", D, M, "the client went away mid-request"),
):
    add(FU, ident, typ, rr, conf, U["fastapi"], why)
PR = "prometheus"
for ident, typ, rr, conf, why in (
    ("context deadline exceeded (scrape)", "", D, M, "the target is slow or down: a missed scrape is not data loss"),
    ("out of order sample", "", N, M, "a duplicate or late sample: the source's clock"),
    ("remote write: 429 / 5xx", "", D, M, "the receiver is throttling or down: the queue retries"),
    ("WAL corruption / TSDB errors", "", N, M, "the data directory: a human looks"),
):
    add(PR, ident, typ, rr, conf, U["prom"], why)
GR = "grafana"
for ident, typ, rr, conf, why in (
    ("datasource proxy: 502 bad gateway", "", D, M, "the data source did not answer"),
    ("login failed: invalid username or password", "auth_rejected", N, H, "wrong credentials"),
    ("database is locked (SQLite)", "", D, M, "another writer holds it: look first"),
    ("alert rule evaluation failed", "", D, M, "the data source's own error decides"),
):
    add(GR, ident, typ, rr, conf, U["grafana"], why)
VE = "vector"
for ident, typ, rr, conf, why in (
    ("sink: request failed, retries exhausted", "", D, M, "the destination's status decides; events are buffered or dropped by config"),
    ("buffer is full (backpressure)", "", D, M, "the sink is slower than the source"),
    ("configuration error: unknown component", "", N, H, "the config is wrong"),
    ("source: address already in use", "", N, M, "two processes want the port"),
):
    add(VE, ident, typ, rr, conf, U["vector"], why)
SU = "superset"
for ident, typ, rr, conf, why in (
    ("SupersetSecurityException", "permission_denied", N, H, "the role lacks access"),
    ("SupersetTimeoutException (query timeout)", "", D, M, "the query is slow: the SQL decides"),
    ("DBAPIError via SQLAlchemy dialect", "", D, M, "read the driver's number"),
    ("celery task failed (async query)", "", D, M, "the worker's own error decides"),
    ("CSRF token missing or invalid", "", N, H, "a client or proxy configuration"),
):
    add(SU, ident, typ, rr, conf, U["superset"], why)

# ------------------------------------------------------------------ Paimon and Lance (light; names need evidence)
for comp, ident, why in (
    ("paimon", "commit conflict on snapshot", "two writers raced: read the table's new state; the exact class name needs evidence"),
    ("paimon", "snapshot not exist", "an expired snapshot was asked for: the retention setting decides"),
    ("lance", "commit conflict (retryable)", "two writers raced: read the dataset's new version; the exact name needs evidence"),
    ("lance", "dataset not found", "wrong URI or late"),
):
    add(comp, ident, "commit_conflict" if "conflict" in ident else "source_missing", D, L, U[comp], why)


# ------------------------------------------------------------------ names the second reader found missing
# Each carries the page the second reader gave for it (the source at the pinned version, or the
# documentation); the answers are the conservative ones: where the outcome of a request is
# unknown or a setting decides, the entry stops (no / depends) and the type is an escalating one
# (no type where the type's own rule would re-run, as for a commit conflict or a throttle).
_RAW = "https://raw.githubusercontent.com/"
_X = {
    "pg_codes": _RAW + "postgres/postgres/REL_16_4/src/backend/utils/errcodes.txt",
    "psy": _RAW + "psycopg/psycopg/3.3.10/psycopg/psycopg/errors.py",
    "sqla": _RAW + "sqlalchemy/sqlalchemy/rel_2_1_10/lib/sqlalchemy/exc.py",
    "sr": _RAW + "StarRocks/starrocks/4.1.8/fe/fe-spi/src/main/java/com/starrocks/common/ErrorCode.java",
    "pymysql_cr": _RAW + "PyMySQL/PyMySQL/v1.2.4/pymysql/constants/CR.py",
    "pol": _RAW + "apache/polaris/apache-polaris-1.9.1/runtime/service/src/main/java/org/apache/polaris/service/exception/IcebergExceptionMapper.java",
    "rest_yaml": _RAW + "apache/iceberg/apache-iceberg-1.12.0/open-api/rest-catalog-open-api.yaml",
    "rest_handlers": _RAW + "apache/iceberg/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/rest/ErrorHandlers.java",
    "s3_cond": "https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html",
    "s3": "https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html",
    "sw": _RAW + "seaweedfs/seaweedfs/4.54/weed/s3api/s3err/s3api_errors.go",
    "s3a": _RAW + "apache/hadoop/rel/release-3.4.2/hadoop-tools/hadoop-aws/src/main/java/org/apache/hadoop/fs/s3a/S3ARetryPolicy.java",
    "botocore": _RAW + "boto/botocore/1.44.23/botocore/exceptions.py",
    "arrow_err": _RAW + "apache/arrow/apache-arrow-26.0.1/python/pyarrow/error.pxi",
    "s3fs": _RAW + "fsspec/s3fs/main/s3fs/errors.py",
    "requests": _RAW + "psf/requests/v2.34.2/src/requests/exceptions.py",
    "urllib3": _RAW + "urllib3/urllib3/main/src/urllib3/exceptions.py",
    "paramiko": _RAW + "paramiko/paramiko/main/paramiko/ssh_exception.py",
    "spark_deploy": _RAW + "apache/spark/v4.1.4/core/src/main/scala/org/apache/spark/deploy/DeployMessage.scala",
    "operator": _RAW + "kubeflow/spark-operator/master/api/v1beta2/sparkapplication_types.go",
    "k8s_ev": _RAW + "kubernetes/kubernetes/v1.33.0/pkg/kubelet/events/event.go",
    "k8s_node": _RAW + "kubernetes/kubernetes/v1.33.0/pkg/kubelet/nodestatus/setters.go",
    "docker_run": _RAW + "docker/cli/v29.10.1/cli/command/container/run.go",
    "docker_kill": "https://docs.docker.com/reference/cli/docker/container/kill/",
    "lance": _RAW + "lance-format/lance/main/rust/lance-core/src/error.rs",
    "paimon": _RAW + "apache/paimon/master/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java",
    "opendal": _RAW + "apache/opendal/main/core/core/src/types/error.rs",
    "kc": _RAW + "keycloak/keycloak/26.8.2/services/src/main/java/org/keycloak/protocol/oidc/TokenManager.java",
    "nginx": "https://nginx.org/en/docs/http/ngx_http_limit_req_module.html",
}
ADDED: set[tuple[str, str]] = set()    # named by the second reader as missing; its page is the evidence
for comp, ident, typ, rr, why, url in (
    # PostgreSQL: a transaction whose outcome is unknown is never re-run blind
    (PG, "08007 transaction_resolution_unknown", "commit_state_unknown", N, "the connection broke during COMMIT: whether it committed is unknown; compare the result before anything runs again", "pg_codes"),
    (PG, "40003 statement_completion_unknown", "commit_state_unknown", N, "the connection broke mid-statement: whether it ran is unknown; compare the result first", "pg_codes"),
    (PG, "08004 sqlserver_rejected_establishment_of_sqlconnection", "", D, "the server refused the connection (pg_hba, a limit): the reason decides", "pg_codes"),
    (PG, "08P01 protocol_violation", "", D, "a client or proxy speaks the protocol wrongly: a human looks", "pg_codes"),
    (PS, "psycopg.errors.TransactionResolutionUnknown", "commit_state_unknown", N, "SQLSTATE 08007: compare the result before a re-run", "psy"),
    (PS, "psycopg.errors.StatementCompletionUnknown", "commit_state_unknown", N, "SQLSTATE 40003: compare the result before a re-run", "psy"),
    (SA, "sqlalchemy.exc.DisconnectionError", "connection_lost", D, "the pool's connection died: the pool recovers, an external write in flight is not known", "sqla"),
    (SA, "sqlalchemy.exc.InvalidatePoolError", "connection_lost", D, "the pool was invalidated: separate the pool's repair from any write that was in flight", "sqla"),
    # StarRocks: the FE's own numbers
    (S, "StarRocks 1203 ERR_TOO_MANY_USER_CONNECTIONS", "", D, "a per-user connection limit: raise it or wait for connections; a human decides", "sr"),
    (S, "StarRocks 5024 ERR_TIMEOUT", "", D, "an operation reached its time limit: it may have run; the plan decides", "sr"),
    (S, "StarRocks 5074 ERROR_REFRESH_EXTERNAL_TABLE_FAILED", "", D, "the refresh of an external (Iceberg) table failed: the external catalog decides", "sr"),
    (S, "StarRocks 5077 ERR_QUERY_CANCELLED_BY_CRASH", "connection_lost", D, "the query was cancelled because a node crashed: it may have partly run", "sr"),
    (S, "StarRocks 5203 ERR_ACCESS_DENIED", "permission_denied", N, "the user lacks the privilege", "sr"),
    (S, "StarRocks 5204 ERR_ACCESS_DENIED_FOR_EXTERNAL_ACCESS_CONTROLLER", "permission_denied", N, "the external access controller refused it", "sr"),
    (S, "StarRocks 5300 ERR_LOCK_ERROR", "", D, "a lock was not acquired: nothing ran; who holds it decides", "sr"),
    (S, "StarRocks 5903 ERR_WAREHOUSE_SUSPENDED", "", D, "the warehouse is suspended: resuming it is a decision", "sr"),
    (S, "StarRocks 5904 ERR_WAREHOUSE_UNAVAILABLE", "", D, "the warehouse is not available", "sr"),
    (S, "StarRocks 5905 ERR_NO_NODES_IN_WAREHOUSE", "", D, "the warehouse has no nodes", "sr"),
    (PM, "pymysql CR_SERVER_GONE_ERROR 2006", "connection_lost", D, "client code: the connection died; the last statement may have run", "pymysql_cr"),
    (PM, "pymysql CR_SERVER_LOST 2013", "connection_lost", D, "client code: lost during the query; it may have run on the backend", "pymysql_cr"),
    # Polaris, by the names its exception mapper turns into a status
    (P, "HTTP 408 TimeoutException", "connection_lost", D, "the server timed out the request: it may have run; compare before a re-run", "pol"),
    (P, "HTTP 409 NamespaceNotEmptyException", "", N, "the namespace still has tables: the same call fails the same way", "pol"),
    (P, "HTTP 400 ValidationException", "", N, "the request is not valid: the same request fails the same way", "pol"),
    (P, "HTTP 404 FileIOUnknownHostException", "source_missing", D, "the storage host does not resolve: a configuration decides", "pol"),
    (P, "HTTP 503 SlowDownException (Retry-After)", "", D, "the spec's throttle: wait as long as Retry-After says, only for a request that did not run", "rest_yaml"),
    (P, "HTTP 503 on a commit (Java ErrorHandlers)", "commit_state_unknown", N, "the commit's answer may be lost: compare snapshots", "rest_handlers"),
    # object stores
    (S3, "ConditionalRequestConflict", "", D, "409: a concurrent conditional write; check the multipart resume path, read the object first", "s3_cond"),
    (S3, "InvalidPart", "", N, "a part of the multipart upload is wrong or missing", "s3"),
    (S3, "InvalidPartOrder", "", N, "the parts are not in order", "s3"),
    (S3, "NoSuchVersion", "source_missing", D, "the version id is wrong or gone", "s3"),
    ("s3a", "HttpChannelEOFException", "connection_lost", D, "the channel ended early: the request may have run", "s3a"),
    ("s3a", "NoVersionAttributeException", "", N, "the object lacks the version attribute the job requires", "s3a"),
    ("s3a", "AWSUnsupportedFeatureException", "", N, "the store does not offer this feature: a configuration to fix", "s3a"),
    # client libraries
    (B, "botocore.exceptions.PartialCredentialsError", "auth_rejected", N, "only part of the credentials are set: configuration", "botocore"),
    (B, "botocore.exceptions.CredentialRetrievalError", "auth_rejected", D, "the credential provider failed: the provider's own error decides", "botocore"),
    (B, "botocore.exceptions.FlexibleChecksumError", "connection_lost", D, "the checksum did not match: the bytes changed; do not trust a re-run blindly", "botocore"),
    (B, "botocore.exceptions.ResponseStreamingError", "connection_lost", D, "the response body broke mid-stream: the request may have run", "botocore"),
    ("pyarrow-fs", "pyarrow.lib.ArrowCapacityError", "", N, "a value does not fit the array's capacity: the data or the chunking decides", "arrow_err"),
    ("pyarrow-fs", "pyarrow.lib.ArrowCancelled", "", D, "the operation was cancelled by a signal or a caller: by whom decides", "arrow_err"),
    ("s3fs", "s3fs: FileExistsError", "", N, "the object exists: look before writing", "s3fs"),
    ("requests-urllib3", "requests.exceptions.ChunkedEncodingError", "connection_lost", D, "the body broke mid-transfer: the request may have run", "requests"),
    ("requests-urllib3", "urllib3.exceptions.ReadTimeoutError", "connection_lost", D, "the server did not answer in time: the request may have run", "urllib3"),
    ("requests-urllib3", "urllib3.exceptions.ProxyError", "", D, "the proxy refused or failed: the proxy's own error decides", "urllib3"),
    ("paramiko", "paramiko.BadAuthenticationType", "auth_rejected", N, "the server does not accept that authentication method", "paramiko"),
    ("paramiko", "paramiko.IncompatiblePeer", "", N, "no algorithm both sides support: configuration", "paramiko"),
    # execution
    ("spark-standalone", "ApplicationRemoved", "", D, "the master removed the application: the final state and who removed it decide", "spark_deploy"),
    ("spark-standalone", "ExecutorUpdated", "", D, "an executor's state changed: read the final state", "spark_deploy"),
    ("spark-operator", "SparkApplication state SUSPENDING", "", D, "the application is being suspended; the operator's own retry policy decides", "operator"),
    ("kubernetes-runtime", "FailedCreatePodContainer", "", D, "the kubelet could not create the container: the runtime's message decides", "k8s_ev"),
    ("kubernetes-runtime", "FailedMountOnFilesystemMismatch", "", N, "the volume's filesystem does not match: a configuration to fix", "k8s_ev"),
    ("kubernetes-runtime", "NodeHasInsufficientMemory", "", D, "the node is short of memory: a pod may be evicted next; the node decides", "k8s_node"),
    ("docker", "exit status 137 (external kill)", "", D, "killed from outside (docker kill, the OOM killer): who killed it decides", "docker_kill"),
    # tables and storage
    ("lance", "CommitStatusUnknownError", "commit_state_unknown", N, "the commit may have landed: compare the dataset's versions, do not re-run", "lance"),
    ("lance", "CommitConflict", "", D, "another writer committed first: read the new version", "lance"),
    ("lance", "RetryableCommitConflict", "", D, "the conflict the library itself retries: read the new version", "lance"),
    ("paimon", "DataEvolutionRowRangeConflictException", "", D, "two writers touched the same row range: read the table's new state", "paimon"),
    ("opendal", "ErrorKind::Conflict", "", D, "the operation conflicts with the store's state", "opendal"),
    ("opendal", "ErrorKind::ChecksumMismatch", "connection_lost", D, "the bytes changed: do not trust a re-run blindly", "opendal"),
    ("opendal", "ErrorKind::IsSameFile", "", N, "source and target are the same file", "opendal"),
    # auth and proxy
    (K, "invalid_grant: Offline session not active", "auth_rejected", D, "the offline session ended: get a new offline token", "kc"),
    (K, "invalid_grant: Client session not active", "auth_rejected", D, "the client session ended: log in again", "kc"),
    ("nginx", "limit_req rejection (503 by default)", "", D, "the proxy's own rate limit, not the upstream's 503: wait only if the request did not run", "nginx"),
):
    add(comp, ident, typ, rr, M, _X[url], why)
    ADDED.add((comp, ident))


def review() -> dict[tuple[str, str], dict]:
    """The second reader's decisions (components_review.csv), per (project, id): `adopted`
    (its type and re-run answer now stand), `rejected` (its answer was looser than ours, so
    ours stays) or `needs-evidence` (it could not settle the entry). An entry it does not
    list was agreed with. `severity` says whether it called the issue unsafe, and `expect`
    whether the settled type escalates by default or keeps a conditional wait."""
    path = os.path.join(os.path.dirname(__file__), "components_review.csv")
    with open(path, encoding="utf-8", newline="") as f:
        return {(r["project"], r["id"]): r for r in csv.DictReader(f)}


def _plain_retry_types() -> set[str]:
    """The error types whose rule re-runs as it is (a retry or a wait), from the bundled rules."""
    from remediator.public_eval import judge
    return {r["error_code"] for r in judge.ruleset()["rules"]
            if r["action"] in ("retry", "retry_after")}


def rows(seaweedfs_table: str | None = None) -> list[dict]:
    """The catalog rows, in the columns of catalog_map.csv plus `version`, with the review
    applied: every row is `codex-reviewed` unless the reviewer could not settle it, in which
    case it is `needs-evidence`, escalates, and never says a plain re-run is allowed."""
    out = []
    for comp, ident, typ, rerun, conf, page, why in E:
        out.append((comp, ident, typ, rerun, conf, page, why))
    for code, status in _seaweed(seaweedfs_table):
        typ, rerun, conf, why = SW_SPECIAL.get(code, (
            "", N if (status or 400) < 500 else D, H if (status or 400) < 500 else M,
            "a request the client got wrong: the same request fails the same way"
            if (status or 400) < 500 else "a server error: the request may have run"))
        out.append((SW, code, typ, rerun, conf, U["sw"], why))
    decided = review()
    plain = _plain_retry_types()
    final = []
    for comp, ident, typ, rerun, conf, page, why in out:
        d = decided.get((comp, ident))
        prov, rev = "codex-reviewed", ("added-from-review" if (comp, ident) in ADDED else "agreed")
        if d and d["decision"] in ("adopted", "rejected"):
            rev = d["decision"]
            conf = M if conf == L else conf          # a second reader settled it
            if rev == "adopted":
                typ, rerun = d["type"], d["rerun"]
            why = d["note"] or why
            page = d["evidence_url"] or page
        elif d:                                       # needs-evidence
            rev, prov, conf = "needs-evidence", "needs-evidence", L
            rerun = rerun if rerun == N else D
            typ = "unknown" if (typ or "unknown") in plain else typ
        elif conf == L:
            prov, rev, rerun = "needs-evidence", "needs-evidence", (rerun if rerun == N else D)
        final.append({"project": comp, "version": V[comp], "id": ident, "our_type": typ,
                      "rerun": rerun, "provenance": prov, "confidence": conf, "reason": why,
                      "classifier_says": "", "review": rev, "evidence_url": page})
    return final


def safety(rows_: list[dict] | None = None) -> dict:
    """How many entries say stop (no/depends) while their type's rule still re-runs as it is,
    and how many say a plain re-run is fine."""
    plain = _plain_retry_types()
    rs = rows_ if rows_ is not None else rows()
    bad = [r for r in rs if r["rerun"] in (N, D) and (r["our_type"] or "unknown") in plain]
    return {"entries": len(rs), "stop_but_type_reruns": len(bad),
            "plain_rerun_allowed": sum(r["rerun"] == R for r in rs)}


def classifier_says(row: dict) -> str:
    """What the classifier gives for the S3 codes, as the AWS SDK for Java prints them."""
    from remediator.public_eval import judge as J
    if row["project"] in ("aws-s3-codes", "seaweedfs-s3") and re.fullmatch(r"[A-Za-z]+", row["id"]):
        line = (f"software.amazon.awssdk.services.s3.model.S3Exception: {row['id']} "
                f"(Service: S3, Status Code: 503)" if row["id"] == "SlowDown" else
                f"software.amazon.awssdk.services.s3.model.S3Exception: {row['id']} "
                f"(Service: S3, Status Code: 400)")
        return J.judge(line)["error_code"]
    return ""


COLUMNS = ["project", "version", "id", "our_type", "rerun", "provenance", "confidence", "reason",
           "classifier_says", "review", "evidence_url"]


def export(seaweedfs_table: str | None = None) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, COLUMNS, lineterminator="\n")
    w.writeheader()
    for r in rows(seaweedfs_table):
        r["classifier_says"] = classifier_says(r)
        w.writerow(r)
    return buf.getvalue()


if __name__ == "__main__":
    sys.stdout.write(export(sys.argv[1] if len(sys.argv) > 1 else None))
