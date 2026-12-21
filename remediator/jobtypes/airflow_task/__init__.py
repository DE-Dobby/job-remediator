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
    connection_lost             ConnectionResetError, BrokenPipeError, ConnectionError,
                                TimeoutError: the other side may have acted; a human decides
    http_read_timeout           ReadTimeout / "Read timed out", or the task SDK's
                                API_SERVER_ERROR with exception_type ReadTimeout

and then, by the vocabulary a task's exception uses (VOCABULARY below: class names and
phrases, matched in the exception the task failed with and its causes, never in the
log's other lines):

    upstream_failure_reported   a task that only reports that an upstream task failed;
                                it names which, and is not an incident of its own
    freshness_not_met           a data freshness or lag monitor is not met
    validation_failed           a data validation or quality check found bad data
    remote_command_failed       an SSH operator or ssh command exited non-zero
    task_timeout                AirflowTaskTimeout, AirflowSensorTimeout, TimeoutExpired;
                                told hung from slow by the log's own output (see timeout())
    unknown                     anything else

A task whose own exception says nothing (a BashOperator's "Bash command failed", a
subprocess error) is read a second time from the last lines its command printed: the
traceback of a script it ran, an ssh or curl error. Only those lines, never the whole log.

The failures below are told apart by `signature` (SIGNATURES): the wording the libraries
print for an SSH, HTTP, database or object-storage failure. They are tested before the
generic Python ones above, because their text also carries "Permission denied" or
"Connection refused".

Where each phrase comes from is cited next to the type in infra/sql/02-ops-seed.sql.
These last five were never read in a production log: a task that words its failure
otherwise stays `unknown`.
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
              "ConnectionResetError", "ConnectionAbortedError", "BrokenPipeError",
              "CommitFailedException", "CommitStateUnknownException", "ServiceUnavailableError",
              "ServerError", "AuthorizationExpiredError", "UnauthorizedError", "ForbiddenError",
              "TooManyRequestsError", "RESTError", "NotInstalledError", "ModuleNotFoundError",
              "ImportError",
              "ReadTimeout", "ConnectTimeout", "URLError", "HTTPError", "FileNotFoundError",
              "OSError", "RuntimeError", "ValueError", "KeyError", "AirflowRuntimeError",
              "AirflowException", "AirflowTaskTimeout", "AirflowSensorTimeout",
              "AirflowFailException", "CalledProcessError", "TimeoutExpired", "SSHException",
              "ValidationError", "AssertionError", "NoValidConnectionsError", "AuthenticationException",
              "OperationalError", "ClientError", "EndpointConnectionError", "HttpErrorException",
              "DeadlockDetected", "SerializationFailure", "NoSuchTableError")
ERRNOS = (2, 13, 104, 110, 111, 113)
OUTPUT_LINES = 30         # last lines a task's command printed, kept for a second reading
GENERIC_WRAPPERS = ("bash command failed", "calledprocesserror", "non-zero exit",
                    "returned non-zero", "subprocess", "command failed")

# The closed vocabulary of the task types told apart by wording: error_code ->
# (exception class names, lower-case phrases). A class matches by its last name part;
# a phrase matches anywhere in "class: message" of the failure or one of its causes.
VOCABULARY = {
    # PyIceberg's REST client (pyiceberg.exceptions) and the Python import errors.
    "commit_conflict": (("CommitFailedException",),
                        ("requirement failed:", "stale table metadata", "branch main has changed")),
    # A 5xx on a catalog call: the task log does not say whether it was a read or a
    # commit, and a commit may have landed, so these are read as an unknown outcome.
    "commit_state_unknown": (("CommitStateUnknownException", "ServiceUnavailableError",
                              "ServerError"), ()),
    "auth_expired": (("AuthorizationExpiredError",),
                     ("token has expired", "token is expired", "token expired", "jwt expired",
                      "authorization expired", "credentials have timed out")),
    "auth_rejected": (("UnauthorizedError", "OAuthError"), ()),
    "source_missing": (("NoSuchTableError", "NoSuchNamespaceError", "NoSuchViewError",
                        "NoSuchIcebergTableError"), ()),
    "catalog_throttled": (("TooManyRequestsError",), ()),
    "dependency_missing": (("ModuleNotFoundError", "ImportError", "NotInstalledError",
                            "AirflowOptionalProviderFeatureException", "PackageNotFoundError",
                            "DistributionNotFound"),
                           ("no module named", "cannot import name", "cannot open shared object file",
                            "no matching distribution", "dll load failed")),
    "upstream_failure_reported": (
        ("UpstreamTaskFailed", "UpstreamFailed", "UpstreamFailure", "UpstreamTaskFailure"),
        ("upstream task", "upstream_failed", "upstream failed", "upstream failure",
         "upstream dag", "upstream run", "failed upstream")),
    "freshness_not_met": (
        ("FreshnessError", "FreshnessCheckFailed", "StaleDataError", "DataNotFreshError",
         "LagExceededError", "LagThresholdExceeded"),
        ("freshness", "is stale", "are stale", "stale data", "not fresh", "lag exceeds",
         "lag exceeded", "lag threshold", "is lagging", "data is older than", "is too old",
         "is behind by", "no new data", "latest partition is older", "consumer lag",
         "kafka lag", "lag is above", "watermark is behind")),
    "validation_failed": (
        ("ValidationError", "ValidationException", "ParamValidationError", "DataValidationError", "DataQualityError", "DataQualityCheckFailed",
         "ExpectationValidationError", "SchemaValidationError", "CheckFailure"),
        ("data quality", "validation failed", "validation check", "data validation",
         "tests have failed", "test failed", "expectations failed", "expectation failed",
         "row count mismatch", "null values found", "records failed the check",
         "pass value", "quality check", "checks have failed", "check(s) failed", "failed the check",
         "dbt test", "failure in test", "expectation_suite")),
    "remote_command_failed": (
        ("SSHException",),
        ("ssh operator error", "ssh command failed", "remote command failed",
         "remote command exited", "ssh command timed out")),
    "task_timeout": (
        ("AirflowTaskTimeout", "AirflowSensorTimeout", "TimeoutExpired", "TaskDeferralTimeout"),
        ("timeout, pid", "sensor has timed out", "exceeded execution_timeout")),
}

# The wording of failures that libraries print the same way for every program. Phrases are
# compared in lower case. Each list is one failure; where a phrase is from is in the seed's
# comment on the type (infra/sql/02-ops-seed.sql).
SSH_AUTH = ("authenticationexception", "authentication failed.", "permission denied (publickey",
            "permission denied (password", "permission denied, please try again",
            "no authentication methods available", "host key verification failed",
            "badhostkeyexception", "remote host identification has changed",
            "passwordrequiredexception")
SSH_CONNECT = ("novalidconnectionserror", "unable to connect to port", "ssh: connect to host",
               "connection timed out during banner exchange", "error reading ssh protocol banner",
               "ssh_exchange_identification", "kex_exchange_identification")
DB_AUTH = ("password authentication failed", "access denied for user", "no pg_hba.conf entry",
           "ora-01017")
DB_CONFLICT = ("deadlock detected", "deadlockdetected", "deadlock found when trying to get lock",
               "could not serialize access", "serializationfailure",
               "lock wait timeout exceeded", "canceling statement due to lock timeout")
DB_LOST = ("server closed the connection unexpectedly", "ssl connection has been closed unexpectedly",
           "ssl syscall error: eof detected", "lost connection to mysql server during query",
           "mysql server has gone away", "terminating connection due to administrator command",
           "ora-03113")
DB_UNAVAILABLE = ("the database system is starting up", "the database system is shutting down",
                  "the database system is in recovery mode", "too many connections",
                  "remaining connection slots are reserved", "sorry, too many clients",
                  "could not connect to server", "connection to server at",
                  "can't connect to mysql server", "can't connect to local mysql")
DB_PRIVILEGE = ("permission denied for table", "permission denied for schema",
                "permission denied for relation", "permission denied for database",
                "insufficientprivilege", "command denied to user", "must be owner of")
S3_THROTTLE = ("(slowdown)", "slowdown:", "slow_down", "please reduce your request rate",
               "(requestlimitexceeded)", "(throttling)", "throttlingexception",
               "(503) when calling")
S3_EXPIRED = ("(expiredtoken)", "expiredtokenexception", "provided token has expired",
              "security token included in the request is expired")
S3_CREDENTIALS = ("(invalidaccesskeyid)", "(signaturedoesnotmatch)", "nocredentialserror",
                  "unable to locate credentials", "access key id you provided does not exist")
S3_DENIED = ("(accessdenied)", "accessdenied:")
S3_MISSING = ("(nosuchbucket)", "(nosuchkey)", "nosuchkey:", "nosuchbucket:",
              "an error occurred (404) when calling")
S3_ENDPOINT = ("could not connect to the endpoint url", "endpointconnectionerror")
DNS = ("name or service not known", "temporary failure in name resolution", "gaierror",
       "nodename nor servname provided", "could not resolve host", "could not translate host name",
       "no address associated with hostname")
_DB_OBJECT = re.compile(r"\b(?:relation|database|schema|table|column) [\"'`][^\"'`]+[\"'`] "
                        r"(?:does not exist|doesn't exist)|unknown database", re.I)
_DB_ROLE = re.compile(r"\brole [\"'][^\"']+[\"'] does not exist", re.I)
HTTP_STATUS = tuple(re.compile(rx, re.I) for rx in (
    r"\b([45]\d\d) (?:Client|Server) Error\b",
    r"(?:^|: )([45]\d\d):\s?[A-Za-z]",
    r"\b([45]\d\d), message='",
    r"status[ _]?code[=: ]+'?([45]\d\d)\b",
    r"\bHTTP(?:/\d(?:\.\d)?)?[ :]+([45]\d\d)\b",
    r"(?:Client|Server) error '([45]\d\d) ",
    r"\bresponse status[=: ]+([45]\d\d)\b"))
UPSTREAM_NAMES = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]*")
# The last line of a failed `remediator dbt` (dbt_resume.py): error code, failure mode
DBT_VERDICT = "remediator dbt verdict:"
NON_ZERO_EXIT = re.compile(r"non-zero exit (?:status|code)[ =:]*(-?\d+)|exit status[ =:]+(-?\d+)", re.I)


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
           "exit_code": None, "try_number": None, "output_tail": [], "output_lines": 0,
           "last_output_at": None, "failed_at": None}
    for r in records:
        event = tasklog.scrub(str(r.get("event") or ""))
        if tasklog.is_output(r):
            out["output_lines"] += 1
            out["output_tail"] = (out["output_tail"] + [event[:LINE_MAX]])[-OUTPUT_LINES:]
            if isinstance(r.get("timestamp"), str):
                out["last_output_at"] = r["timestamp"]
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
        if isinstance(r.get("timestamp"), str) and out["failed_at"] is None:
            out["failed_at"] = r["timestamp"]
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


def _wrapped(task: dict) -> bool:
    """True if the task's own exception says nothing about the cause: a command that
    exited non-zero (BashOperator, subprocess) or no exception text at all. The cause is
    then in what the command printed last."""
    own = " ".join(f"{e.get('class') or ''}: {e.get('message') or ''}"
                   for e in task.get("exceptions") or []) or (task.get("message") or "")
    return not own.strip() or any(w in own.lower() for w in GENERIC_WRAPPERS)


def _texts(task: dict) -> list[str]:
    """Every 'class: message' the failure carries, the raised exception first. For a task
    that only says its command failed, then the last lines the command printed, last first."""
    own = [f"{e.get('class') or ''}: {e.get('message') or ''}"
           for e in reversed(task.get("exceptions") or [])] or [task.get("message") or ""]
    if task.get("output_tail") and _wrapped(task):
        own += [line for line in reversed(task["output_tail"]) if line.strip()]
    return own


def _has(texts: list[str], *needles: str) -> str | None:
    return next((t for t in texts if any(n in t for n in needles)), None)


def _by_vocabulary(texts: list[str], code: str) -> str | None:
    """Return the first 'class: message' the vocabulary of `code` matches, or None."""
    names, phrases = VOCABULARY[code]
    for t in texts:
        head = t.split(":", 1)[0].split(".")[-1].strip()
        low = t.lower()
        if head in names or any(p in low for p in phrases):
            return t
    return None


def upstream_task(text: str) -> str | None:
    """Return the first task name an upstream-failure message lists, or None.

    Reads what follows the first colon or bracket after the word "upstream", e.g.
    "Upstream task(s) failed: ['load_orders', 'load_users']" gives load_orders.
    """
    low = text.lower()
    tail = text[low.index("upstream"):] if "upstream" in low else ""
    for sep in ("[", ":"):
        i = tail.find(sep)
        if i >= 0:
            m = UPSTREAM_NAMES.search(tail[i + 1:])
            if m and m.group().lower() not in ("task", "tasks", "failed", "dag", "run"):
                return m.group()
    return None


def _remote_exit(texts: list[str]) -> str | None:
    """Return the text of an ssh command's non-zero exit, from an SSH operator's error or
    a subprocess error whose command is ssh, or None."""
    for t in texts:
        low = t.lower()
        if ("ssh operator error" in low and "exit status" in low) or (
                "non-zero exit" in low and re.search(r"\bssh\b", low)):
            return t
    return None


def _any(texts: list[str], *phrases: str) -> str | None:
    """Return the first text that holds one of the phrases (compared in lower case)."""
    low = [(t, t.lower()) for t in texts]
    return next((t for t, lt in low if any(p in lt for p in phrases)), None)


def http_status(texts: list[str]) -> tuple[int, str] | None:
    """Return (status, text) of the first HTTP error status the texts name, or None.

    The shapes read are requests' ("429 Client Error: Too Many Requests for url"), Airflow's
    HTTP hook ("502:Bad Gateway"), aiohttp's ("503, message='Service Unavailable'") and the
    plain "status code: 500" / "HTTP 502"."""
    for t in texts:
        for rx in HTTP_STATUS:
            m = rx.search(t)
            if m:
                return int(m.group(1)), t
    return None


def signature(texts: list[str]) -> tuple[str, str | None, str] | None:
    """Return (error_code, failure_mode, evidence line) for the SSH, HTTP, database,
    object-storage and catalog failures the libraries word the same way everywhere, or None.

    Tested before the generic Python names: "Permission denied (publickey)" is an
    authentication failure, not a file, and "Connection refused" is a database that is not up
    as much as a service that is not. Each line below is one wording a library prints
    (paramiko, OpenSSH, psycopg2/libpq, MySQL, botocore, requests, PyIceberg); none is read from
    a job's own message.
    """
    # SSH (paramiko, OpenSSH): who answered, and whether the login worked
    if _any(texts, *SSH_AUTH):
        return "auth_rejected", "ssh_auth", "the ssh login was refused (credentials or host key)"
    if _any(texts, *SSH_CONNECT):
        return ("service_unreachable", "ssh_connect",
                "the ssh connection could not be made: the command never ran")
    # Databases (libpq, MySQL): not up, out of connections, refused the login, a conflict
    if _any(texts, *DB_AUTH) or next((t for t in texts if _DB_ROLE.search(t)), None):
        return "auth_rejected", "db_auth", "the database rejected the login"
    if next((t for t in texts if _DB_OBJECT.search(t)), None):
        return "source_missing", "db_object", "a table or database the task names does not exist"
    if _any(texts, *DB_CONFLICT):
        return ("db_conflict", "deadlock" if _any(texts, "deadlock") else "lock_or_serialization",
                "the database aborted the transaction to resolve a conflict: it left no change")
    if _any(texts, *DB_LOST):
        return ("connection_lost", "db_lost",
                "the database connection broke while the task used it: the statement may have run")
    if _any(texts, *DB_UNAVAILABLE):
        why = _any(texts, *DB_UNAVAILABLE).lower()
        mode = ("starting_up" if "starting up" in why or "recovery" in why or "shutting down" in why
                else "too_many_connections" if "too many" in why or "remaining connection" in why
                else "connect_timeout" if "timeout" in why or "timed out" in why
                else "connection_refused")
        return ("db_unavailable", mode,
                "the database did not accept the connection: the task never reached it")
    if _any(texts, *DB_PRIVILEGE):
        return "permission_denied", "db_privilege", "the database refused the statement (privilege)"
    # Object storage through boto3 / s3fs / pyarrow: the S3 API's own error codes
    if _any(texts, *S3_THROTTLE):
        return ("s3_slowdown", "throttled_503",
                "the object store asked for a lower request rate (SlowDown / 503)")
    if _any(texts, *S3_EXPIRED):
        return "auth_expired", "storage_token_expired", "the storage credentials have expired"
    if _any(texts, *S3_CREDENTIALS):
        return "auth_rejected", "storage_credentials", "the object store rejected the credentials"
    if _any(texts, *S3_DENIED):
        return "permission_denied", "storage_denied", "the object store denied the request"
    if _any(texts, *S3_MISSING):
        return "source_missing", "object_missing", "the bucket or object does not exist"
    if _any(texts, *S3_ENDPOINT):
        return ("service_unreachable", "storage_endpoint",
                "the object store's endpoint could not be reached")
    # DNS: a name that does not resolve is a name to fix
    if _any(texts, *DNS):
        return "host_unreachable", "dns", "a host name did not resolve"
    # A connect that timed out sent nothing
    if _any(texts, "connecttimeout", "connect timeout="):
        return ("service_unreachable", "connect_timeout",
                "the connection could not be made in time: nothing was sent")
    # HTTP, by the status the response carried
    hit = http_status(texts)
    if hit:
        status, _ = hit
        if status == 429:
            return "http_rate_limited", "429", "the service asked for a lower request rate (429)"
        if status in (500, 502, 503, 504):
            return ("http_server_error", str(status),
                    f"the service answered with a server error ({status})")
        if status == 401:
            return "auth_rejected", "http_401", "the service rejected the credentials (401)"
        if status == 403:
            return "permission_denied", "forbidden", "the service refused the request (403)"
        if status == 408:
            return "http_read_timeout", "http", "a request was not answered in time (408)"
        if 400 <= status < 500:
            return ("http_client_error", str(status),
                    f"the service refused the request as wrong ({status}): sending it again "
                    f"gives the same answer")
    return None


def _match(texts: list[str], task: dict) -> tuple[str, str | None, str] | None:
    """Return (error_code, failure_mode, evidence line) of the first branch that matches
    these texts, or None. The first matching branch wins."""
    sig = signature(texts)
    if sig:
        return sig
    # 2) The operating system refused a file. The same file refuses the next attempt.
    if _has(texts, "PermissionError", "[Errno 13]", "Permission denied"):
        return "permission_denied", "file", "the task was refused access"
    # 3) Nothing listens at the address: the service is down or not up yet.
    # (reset, aborted and broken-pipe are the same trouble one step later: the service was
    # there and went away; Python's own names and errnos 104 and 32)
    if _has(texts, "ConnectionRefusedError", "[Errno 111]", "Connection refused"):
        return "service_unreachable", "connection_refused", "a connection the task opened was refused"
    # 4) The other side accepted and did not answer in time.
    hit = _has(texts, "ReadTimeout", "Read timed out", "read operation timed out")
    if hit:
        return ("http_read_timeout", "scheduler_api" if "API_SERVER_ERROR" in hit else "http",
                "a request the task sent was not answered in time")
    # 4b) A connection that was made and then broke, or a timeout that is no HTTP read
    # timeout: the other side may have done what was asked. Recognised, and left to a
    # human, because a re-run of a write can write twice.
    if _has(texts, "ConnectionResetError", "ConnectionAbortedError", "BrokenPipeError",
            "[Errno 104]", "[Errno 32]", "ConnectionError", "TimeoutError"):
        return ("connection_lost", "connection_broke",
                "a connection broke or timed out after it was made: the other side may have acted")
    # 4c) PyIceberg's REST client. Credentials: a 403 is a permission, a 401 may be wrong
    # credentials, only a 419 says expired.
    if _has(texts, "ForbiddenError"):
        return "permission_denied", "forbidden", "the catalog refused the request (403)"
    for code, mode, line in (
            ("commit_conflict", "commit_failed", "the table's metadata changed under the commit"),
            ("commit_state_unknown", "rest_outcome_unknown",
             "the catalog's answer to a request is missing or a 5xx: a commit may have landed"),
            ("auth_expired", "rest_419", "the catalog says the authorization expired"),
            ("auth_rejected", "rest_401", "the catalog rejected the credentials (401)"),
            ("catalog_throttled", "rest_429", "the catalog asked for a lower request rate"),
            ("source_missing", "catalog_object", "the catalog has no such table or namespace")):
        if _by_vocabulary(texts, code):
            return code, mode, line
    # 5) The task's own wording: a closed vocabulary of exception classes and phrases.
    # The upstream report first: its message names the failed task and may say anything.
    if _by_vocabulary(texts, "upstream_failure_reported"):
        return "upstream_failure_reported", "upstream", "the task only reports that an upstream task failed"
    if _by_vocabulary(texts, "freshness_not_met"):
        return ("freshness_not_met", "stale_data",
                "a freshness or lag monitor is not met: the data is older than its bound")
    if _by_vocabulary(texts, "validation_failed"):
        return ("validation_failed", "check_failed",
                "a data validation check failed: the data, not the run, is at fault")
    hit = _remote_exit(texts)
    if hit:
        m = NON_ZERO_EXIT.search(hit)
        code = next((g for g in (m.groups() if m else ()) if g is not None), None)
        mode = {"255": "ssh_error", "126": "remote_missing_command", "127": "remote_missing_command",
                "137": "remote_killed", "143": "remote_killed", "139": "remote_killed"
                }.get(code or "", "remote_exit")
        return ("remote_command_failed", mode,
                "an ssh command exited non-zero" + (f" ({code})" if code else ""))
    if _by_vocabulary(texts, "remote_command_failed"):
        return "remote_command_failed", "remote_timeout", "an ssh command failed or timed out"
    if _by_vocabulary(texts, "task_timeout"):
        return "task_timeout", "deadline", "the task ran past its deadline"
    if _by_vocabulary(texts, "dependency_missing"):
        return "dependency_missing", "python_import", "a module or optional feature is missing"
    return None


def timeout(task: dict) -> tuple[str, str, str]:
    """Return (error_code, failure_mode, evidence line) for a task its deadline ended.

    The scheduler ended it, so nothing says why it took so long. What the log does say is
    whether the task was still doing something: the last line it printed against the moment
    the deadline passed (the task runner's own failure record).

        timeout_hung   nothing was printed for REMEDIATOR_HANG_IDLE_S seconds or more
                       before the deadline (mode `silent`): the task is stuck, or silent
                       and busy; nobody can tell which from outside
        timeout_slow   it was still printing (mode `progressing`): slow, not stuck; the
                       same deadline ends it the same way
        task_timeout   it never printed anything, or the log has no times to compare
                       (mode `deadline`)
    """
    last = tasklog.seconds(task.get("last_output_at"), task.get("failed_at"))
    if not task.get("output_lines") or last is None:
        return ("task_timeout", "deadline",
                "the task ran past its deadline and printed nothing: hung or slow cannot be told")
    idle = config.HANG_IDLE_S
    if last >= idle:
        return ("timeout_hung", "silent",
                f"the task printed nothing for {last:.0f}s before its deadline (limit {idle}s): "
                f"stuck, or silent and busy")
    return ("timeout_slow", "progressing",
            f"the task was still printing {last:.0f}s before its deadline: slow, not stuck")


def _dbt_verdict(task: dict) -> tuple[str, str | None] | None:
    """Return the (error_code, failure_mode) `remediator dbt` printed, or None."""
    for line in reversed(task.get("output_tail") or []) if _wrapped(task) else ():
        if line.startswith(DBT_VERDICT):
            code, mode = (line[len(DBT_VERDICT):].split() + ["-", "-"])[:2]
            return code, None if mode == "-" else mode
    return None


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
    # `remediator dbt` judged every failed node itself and said so on its last line
    told = _dbt_verdict(task)
    if told:
        return out(told[0], told[1], "`remediator dbt` judged the failed nodes")
    hit = _match(texts, task)
    if hit:
        code, mode, line = hit
        if code == "upstream_failure_reported":
            out_ = out(code, mode, line)
            name = upstream_task(_by_vocabulary(texts, code) or "")
            out_["note"] = (f"it reports the failure of upstream task {name}, which is judged "
                            f"where it failed" if name else
                            "it reports an upstream failure, which is judged where it failed")
            return out_
        if code == "task_timeout" and _any(texts, "airflowtasktimeout", "timeout, pid"):
            code, mode, line = timeout(task)       # the scheduler's execution_timeout
        return out(code, mode, line)
    why.append("no signal matched any rule")
    why.extend(f"last error line: {line[:160]}" for line in (task.get("error_lines") or [])[-3:])
    return {"error_code": "unknown", "failure_mode": None, "evidence": why,
            "error_class": error_class, "error_text": error_text}


def resource_of(task: dict, dag_id: str | None = None) -> dict | None:
    """Return the resource the failure points at (tasklog.resource), or None.

    A refused file gives its path; a refused or silent connection gives host:port, read
    from a URL or a `host=…, port=…` in the failure's messages; the scheduler's API
    gives the address the task runner tried, or just its name when the log has none;
    a report of an upstream failure gives `upstream:<dag>.<task>`, the task that failed.
    """
    texts = _texts(task)
    if task.get("not_started"):
        return (tasklog.resource("endpoint", tasklog.endpoint(task.get("server") or ""))
                or tasklog.resource("service", "scheduler_api"))
    if _has(texts, "PermissionError", "[Errno 13]", "Permission denied"):
        return tasklog.resource("path", next(filter(None, map(tasklog.quoted_path, texts)), None))
    if _has(texts, "API_SERVER_ERROR"):
        return tasklog.resource("service", "scheduler_api")
    hit = _by_vocabulary(texts, "upstream_failure_reported")
    if hit:
        # What it points at is the task that failed: the same key whichever task reports it
        name = upstream_task(hit)
        return tasklog.resource("upstream", f"{dag_id}.{name}" if dag_id else name)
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
        "resource": resource_of(task, ident["dag_id"]) if task["failed"] else None,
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
    if kind in ("path", "endpoint", "service", "upstream"):
        add(f"resource.kind={kind}", "resource", kind)
    return [out[k] for k in sorted(out)]


class AirflowTaskJobType:
    """JobType implementation for a plain Airflow task. See jobtypes.JobType."""

    name = "airflow_task"
    # Stored with every classification. Bump it when a branch changes what an existing
    # failure would be labelled.
    classifier_version = "3"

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

    def own_alert(self, cls: dict) -> bool:
        """A task that only reports an upstream failure is not an incident of its own:
        the failure it names alerts where it happened."""
        return cls.get("error_code") != "upstream_failure_reported"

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
