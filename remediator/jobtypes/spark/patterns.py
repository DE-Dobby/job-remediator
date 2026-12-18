"""Failure signatures that are told apart by name: an exception class, a Spark error
condition, or a phrase the source code prints. No stage shape or exit code is involved.

Every signature below is taken from the named source, not from a failure reproduced on
a cluster. Where each name comes from is cited in infra/sql/02-ops-seed.sql next to the
error type. Matching is by substring on purpose: Spark wraps causes ("Job aborted due
to stage failure: ... : <cause class>: <cause message>"), so the cause's class name
often sits inside another exception's message.

    find(log) -> {error_code: (failure_mode, matched text)}

A driver log holds many exceptions that ended nothing: a commit Iceberg retried, a class
a library probed for, a task that was re-run. So the signatures are matched against the
exception the driver died with and its causes (failing_chain), and against every
exception in the log only when the log does not show one.

    failing_chain(lines) -> [{class, message}, ...]    the terminal exception first
    terminal(log)        -> that chain for a parsed log, or None if it shows none

The order between error codes is the classifier's business, not this table's.
"""
from __future__ import annotations

import re

# A JVM exception as it is logged: `<package.Class>: <message>`
_EXC_RE = re.compile(r"((?:[a-z][\w]*\.)+[A-Z]\w*(?:Exception|Error|Throwable))(?:: (.*))?")
# py4j's wrapper around the Java exception a PySpark call died with; the Java exception
# is on the next line, as `: <class>: <message>`
_PY4J_RE = re.compile(r"^\s{0,4}(?:[\w.]+\.)?Py4JJavaError: ")
_PY_EXC_RE = re.compile(r"^((?:[\w.]+\.)?_?\w*(?:Error|Exception|Exit|Interrupt))(?::\s*(.*))?$")
_MAIN = 'Exception in thread "main" '
_CAUSED = "Caused by: "
# Lines of a stack trace that are neither an exception nor the end of the trace
_STACK_RE = re.compile(r"^\s+at |^\s+\.\.\. \d+ (?:more|common frames omitted)|^\s*$"
                       r"|^Driver stacktrace:|^JVM stacktrace:|^\s+Suppressed: ")
_CONDITION_RE = re.compile(r"\[([A-Z][A-Z0-9_.]{3,})\]|\"errorClass\":\s*\"([^\"]+)\"")
CHAIN_MAX = 8            # exceptions kept of one chain: the terminal one and its causes
CHAIN_TEXT = 1000        # characters kept of each message
# A Python traceback is what the driver died with only if the log ends with it: one a
# script caught and logged is followed by the rest of the job. A dying PySpark driver
# logs its shutdown after the traceback, well inside this many lines.
PY_TAIL = 80

# kind 'exc': every needle occurs in one exception's "class: message"
# kind 'err': a Spark error condition equal to the needle or nested under it
# kind 'py' : the Python exception's class name ends with the needle
SIGNATURES: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    # --- code and dependency: the same build fails the same way every time
    ("dependency_missing", "class_not_found", "exc", ("ClassNotFoundException",)),
    ("dependency_missing", "class_not_found", "exc", ("NoClassDefFoundError",)),
    ("dependency_missing", "class_not_found", "err", ("DATA_SOURCE_NOT_FOUND",)),
    ("dependency_missing", "binary_incompatible", "exc", ("NoSuchMethodError",)),
    ("dependency_missing", "binary_incompatible", "exc", ("NoSuchFieldError",)),
    ("dependency_missing", "binary_incompatible", "exc", ("AbstractMethodError",)),
    ("dependency_missing", "binary_incompatible", "exc", ("IncompatibleClassChangeError",)),
    ("dependency_missing", "binary_incompatible", "exc", ("UnsupportedClassVersionError",)),
    # Spark's own conditions for a class, plugin or format library that is not there
    ("dependency_missing", "class_not_found", "err", ("CANNOT_LOAD_CATALOG.PLUGIN_CLASS_NOT_FOUND",)),
    ("dependency_missing", "class_not_found", "err", ("CANNOT_LOAD_FUNCTION_CLASS",)),
    ("dependency_missing", "class_not_found", "err", ("CANNOT_LOAD_PROTOBUF_CLASS",)),
    ("dependency_missing", "class_not_found", "err", ("UDT_CLASS_NOT_FOUND",)),
    ("dependency_missing", "library_not_loaded", "err", ("AVRO_DATA_SOURCE_NOT_ENABLED",)),
    ("dependency_missing", "library_not_loaded", "err", ("AVRO_NOT_LOADED_SQL_FUNCTIONS_UNUSABLE",)),
    ("dependency_missing", "library_not_loaded", "err", ("PROTOBUF_NOT_LOADED_SQL_FUNCTIONS_UNUSABLE",)),
    ("dependency_missing", "python_import", "py", ("ModuleNotFoundError",)),
    ("dependency_missing", "python_import", "py", ("ImportError",)),

    # --- data source: what was read is not what the job expects
    ("data_format", "schema_mismatch", "err",
     ("FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",)),
    ("data_format", "schema_mismatch", "err", ("CANNOT_MERGE_SCHEMAS",)),
    ("data_format", "schema_mismatch", "err", ("INCOMPATIBLE_DATA_FOR_TABLE",)),
    ("data_format", "schema_mismatch", "exc", ("SchemaColumnConvertNotSupportedException",)),
    ("data_format", "schema_mismatch", "exc", ("Parquet column cannot be converted",)),
    ("data_format", "corrupt_file", "err", ("FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",)),
    ("data_format", "corrupt_file", "err", ("CANNOT_READ_FILE_FOOTER",)),
    ("data_format", "corrupt_file", "err", ("MALFORMED_RECORD_IN_PARSING",)),
    ("data_format", "corrupt_file", "exc", ("ParquetDecodingException",)),
    ("data_format", "corrupt_file", "exc", ("is not a Parquet file",)),
    ("data_format", "corrupt_file", "exc", ("org.apache.orc.FileFormatException",)),
    # Input whose format, schema or stored integrity is wrong: the same data fails the same way
    ("data_format", "bad_input", "err", ("AVRO_INCOMPATIBLE_READ_TYPE",)),
    ("data_format", "bad_input", "err", ("CANNOT_PARSE_JSON_FIELD",)),
    ("data_format", "bad_input", "err", ("CANNOT_PARSE_PROTOBUF_DESCRIPTOR",)),
    ("data_format", "bad_input", "err", ("MALFORMED_CSV_RECORD",)),
    ("data_format", "bad_input", "err", ("MALFORMED_PROTOBUF_MESSAGE",)),
    ("data_format", "bad_input", "err", ("MALFORMED_VARIANT",)),
    ("data_format", "bad_input", "err", ("INVALID_VARIANT_FROM_PARQUET",)),
    ("data_format", "bad_input", "err", ("PARQUET_TYPE_ILLEGAL",)),
    ("data_format", "bad_input", "err", ("PARQUET_TYPE_NOT_RECOGNIZED",)),
    ("data_format", "bad_input", "err", ("CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED",)),
    ("data_format", "bad_input", "err", ("STATE_STORE_ROW_CHECKSUM_VERIFICATION_FAILED",)),
    # (Iceberg's NotFoundException is not read: a missing file does not show a corrupt one;
    # check the path and the metadata)

    ("heap", "oom_condition", "err", ("AGGREGATE_OUT_OF_MEMORY",)),
    ("heap", "oom_condition", "err", ("POINTER_ARRAY_OUT_OF_MEMORY",)),
    ("heap", "oom_condition", "err", ("CANNOT_LOAD_STATE_STORE.HDFS_STORE_PROVIDER_OUT_OF_MEMORY",)),
    ("data_format", "bad_input", "err", ("PARQUET_CONVERSION_FAILURE",)),
    # A memory setting below the minimum, said by the condition itself: deterministic
    ("heap", "invalid_executor_memory", "err", ("INVALID_EXECUTOR_MEMORY",)),
    ("driver", "invalid_driver_memory", "err", ("INVALID_DRIVER_MEMORY",)),

    # --- data source: the input is not there (yet)
    ("source_missing", "path_not_found", "err", ("PATH_NOT_FOUND",)),
    ("source_missing", "path_not_found", "err", ("LOAD_DATA_PATH_NOT_EXISTS",)),
    ("source_missing", "path_not_found", "exc", ("Input path does not exist",)),
    # Only with a URI: a FileNotFoundException on a local path is a lost shuffle or
    # spill file, the consequence of a dead executor.
    ("source_missing", "path_not_found", "exc", ("FileNotFoundException", "://")),
    ("source_missing", "file_vanished", "err", ("FAILED_READ_FILE.FILE_NOT_EXIST",)),

    # --- Iceberg commit
    ("commit_state_unknown", "commit_state_unknown", "exc", ("CommitStateUnknownException",)),
    ("commit_conflict", "commit_failed", "exc", ("CommitFailedException",)),
    ("commit_conflict", "validation_conflict", "exc",
     ("org.apache.iceberg.exceptions.ValidationException", "conflicting")),

    # --- object store
    ("s3_slowdown", "throttled_503", "exc", ("AWSServiceThrottledException",)),
    ("s3_slowdown", "throttled_503", "exc", ("SlowDown",)),
    ("s3_slowdown", "throttled_503", "exc", ("Please reduce your request rate",)),
    ("s3_slowdown", "throttled_503", "exc", ("Status Code: 503",)),

    # S3A does not retry an access-denied: the permission is to be fixed
    ("permission_denied", "s3a_access_denied", "exc", ("AccessDeniedException",)),

    # --- credentials that ran out
    # 401 is also what wrong credentials get and a refresh is not visible in a log, so a
    # human decides; 403 is a permission, which a second try does not change.
    ("auth_rejected", "rest_401", "exc", ("iceberg.exceptions.NotAuthorizedException",)),
    ("permission_denied", "rest_403", "exc", ("iceberg.exceptions.ForbiddenException",)),
    ("auth_expired", "storage_token_expired", "exc", ("ExpiredToken",)),
    ("auth_expired", "storage_token_expired", "exc", ("The provided token has expired",)),

    # --- REST catalog not answering
    # (a 503 or 500 from the catalog may come after the commit was applied: the specification
    # lets a server answer 503 for a partly processed request, and Polaris maps internal
    # I/O errors to 503. The outcome is unknown, so a person compares snapshots.)
    ("commit_state_unknown", "rest_503", "exc",
     ("iceberg.exceptions.ServiceUnavailableException",)),
    ("commit_state_unknown", "rest_5xx", "exc", ("iceberg.exceptions.ServiceFailureException",)),
    # (the bare RESTException is not read: it also stands for 405 and 406, and for a
    # response lost in the middle of a commit)
    ("catalog_unavailable", "rest_io", "exc", ("org.apache.hc.", "Timeout")),
    ("catalog_unavailable", "rest_io", "exc", ("HttpHostConnectException",)),
    ("catalog_unavailable", "rest_io", "exc", ("NoHttpResponseException",)),

    # --- network
    # Not read as transient: S3A fails these at once (a host name or a route that is
    # wrong), so the name says to look, not to wait. A reset or a timeout after the
    # connection was made may have reached the other side: a write could be done twice.
    ("host_unreachable", "unknown_host", "exc", ("UnknownHostException",)),
    ("host_unreachable", "no_route", "exc", ("NoRouteToHostException",)),
    ("connection_lost", "connection_reset", "exc", ("Connection reset",)),
    ("network_transient", "connection_refused", "exc", ("java.net.ConnectException",)),
    ("network_transient", "connection_refused", "exc", ("Connection refused",)),
    ("connection_lost", "socket_timeout", "exc", ("SocketTimeoutException",)),
    # Hadoop's RPC client and name node (hadoop-common ConnectTimeoutException; HDFS HA
    # StandbyException is the HA address or failover setting to look at, not read; a
    # SafeModeException is read-only until the name node leaves safe mode: wait for it.
    # A connect timeout never reached the other side.
    ("network_transient", "connect_timeout", "exc", ("ConnectTimeoutException",)),
    ("hdfs_safemode", "name_node_safe_mode", "exc", ("SafeModeException",)),
)


def _entry(line: str) -> dict | None:
    m = _EXC_RE.search(line)
    return {"class": m.group(1), "message": (m.group(2) or "").strip()[:CHAIN_TEXT]} if m else None


def _last_traceback(lines: list[str]) -> tuple[int, dict] | None:
    """Return (line index, {class, message}) of the exception the last Python traceback
    in the log ends with, or None. A traceback quoted inside a Java exception's message
    (a UDF that raised) counts: it is the cause of that exception."""
    last, in_tb = None, False
    for i, line in enumerate(lines):
        if "Traceback (most recent call last)" in line:
            in_tb = True
            continue
        if not in_tb or not line.strip() or line.startswith((" ", "\t")):
            continue                           # 'File "..."' lines and their source lines
        m = _PY_EXC_RE.match(line)
        if m:
            last = (i, {"class": m.group(1), "message": (m.group(2) or "").strip()[:CHAIN_TEXT]})
        in_tb = False
    return last


def failing_chain(lines: list[str]) -> list[dict]:
    """Return the exception that ended the driver and its causes, or [] if the log does
    not show one.

    The exception a driver process died with is, whichever comes last in the log:

        PySpark   `...Py4JJavaError: An error occurred while calling ...`; the wrapper
                  says nothing, the Java exception is on the next line (`: cls: msg`)
        JVM       `Exception in thread "main" cls: msg`
        Python    the exception a traceback ends with, when the log ends there (within
                  PY_TAIL lines): an error raised in the driver script itself, or one
                  PySpark converted (pyspark.errors.exceptions.captured.*)

    Its causes are the `Caused by: cls: msg` lines of the same stack trace. A message is
    kept whole up to CHAIN_TEXT characters, because Spark names the cause inside it
    ("Job aborted due to stage failure: ... : <cause class>: <cause message>").

    Args:
        lines: driver log lines, or the lines of a stored excerpt (which holds no stack
            frames and no traceback headers: the Python form is then not found).
    """
    start = None
    for i, line in enumerate(lines):
        if _PY4J_RE.match(line) and i + 1 < len(lines) and lines[i + 1].startswith(": ") \
                and _EXC_RE.search(lines[i + 1]):
            start = i + 1
        elif line.startswith(_MAIN) and _EXC_RE.search(line):
            start = i
    tb = _last_traceback(lines)
    if tb and tb[0] >= len(lines) - PY_TAIL and (start is None or tb[0] > start) \
            and not _PY4J_RE.match(lines[tb[0]]):
        return [tb[1]]
    if start is None:
        return []
    chain = [_entry(lines[start])]
    for line in lines[start + 1:]:
        if len(chain) >= CHAIN_MAX:
            break
        if line.lstrip().startswith(_CAUSED):
            e = _entry(line)
            if e:
                chain.append(e)
        elif not _STACK_RE.match(line):
            break
    return chain


def terminal(log: dict) -> list[dict] | None:
    """Return the chain of the exception the driver died with for a parsed log, or None
    when the log shows none (the signatures then go over every exception, as before).

    A log parsed before the chain was collected has no `failing_chain`: it is rebuilt
    from the stored excerpt, which keeps the py4j, `Exception in thread` and
    `Caused by` lines.
    """
    chain = log.get("failing_chain")
    if chain is None:
        chain = failing_chain((log.get("excerpt") or "").splitlines())
    return chain or None


def find(log: dict, chain: list[dict] | None = None) -> dict[str, tuple[str, str]]:
    """Match the signatures against a log's error content.

    Args:
        log: collector.parse_log() output; `exceptions`, `error_classes` and
            `python_exc` are read.
        chain: the exception the driver died with and its causes (terminal()). When
            given, only they are matched: an exception that was logged earlier and
            recovered from names nothing. The Python exception of a traceback is
            matched with it when the chain says a Python worker raised.

    Returns:
        {error_code: (failure_mode, the text that matched)}, the first matching
        signature of each error code.
    """
    py = log.get("python_exc") or {}
    if chain:
        texts = [f"{e['class']}: {e['message']}" for e in chain]
        conditions = [a or b for t in texts for a, b in _CONDITION_RE.findall(t)]
        py_all = [(e["class"], e["message"]) for e in chain]
        if any("PythonException" in t for t in texts) and py.get("class"):
            py_all.append((py["class"], py.get("message") or ""))
    else:
        texts = [f"{e['class']}: {e['message']}" for e in (log.get("exceptions") or [])]
        conditions = log.get("error_classes") or []
        py_all = [(py.get("class") or "", py.get("message") or "")]
    found: dict[str, tuple[str, str]] = {}
    for code, mode, kind, needles in SIGNATURES:
        if code in found:
            continue
        hit = None
        if kind == "exc":
            hit = next((t for t in texts if all(n in t for n in needles)), None)
        elif kind == "err":
            hit = next((c for c in conditions
                        if c == needles[0] or c.startswith(needles[0] + ".")), None)
        elif kind == "py":
            hit = next((f"{c}: {m}" for c, m in py_all
                        if c.split(".")[-1].endswith(needles[0])), None)
        if hit:
            found[code] = (mode, hit[:240])
    return found
