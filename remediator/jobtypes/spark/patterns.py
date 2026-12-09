"""Failure signatures that are told apart by name: an exception class, a Spark error
condition, or a phrase the source code prints. No stage shape or exit code is involved.

Every signature below is taken from the named source, not from a failure reproduced on
a cluster. Where each name comes from is cited in infra/sql/02-ops-seed.sql next to the
error type. Matching is by substring on purpose: Spark wraps causes ("Job aborted due
to stage failure: ... : <cause class>: <cause message>"), so the cause's class name
often sits inside another exception's message.

    find(log) -> {error_code: (failure_mode, matched text)}

The order between error codes is the classifier's business, not this table's.
"""
from __future__ import annotations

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
    # Table metadata points at a file that is gone. Waiting does not bring it back.
    ("data_format", "missing_data_file", "exc",
     ("org.apache.iceberg.exceptions.NotFoundException",)),

    # --- data source: the input is not there (yet)
    ("source_missing", "path_not_found", "err", ("PATH_NOT_FOUND",)),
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

    # --- credentials that ran out
    ("auth_expired", "rest_401", "exc", ("iceberg.exceptions.NotAuthorizedException",)),
    ("auth_expired", "rest_403", "exc", ("iceberg.exceptions.ForbiddenException",)),
    ("auth_expired", "storage_token_expired", "exc", ("ExpiredToken",)),
    ("auth_expired", "storage_token_expired", "exc", ("The provided token has expired",)),

    # --- REST catalog not answering
    ("catalog_unavailable", "rest_503", "exc",
     ("iceberg.exceptions.ServiceUnavailableException",)),
    ("catalog_unavailable", "rest_5xx", "exc", ("iceberg.exceptions.ServiceFailureException",)),
    ("catalog_unavailable", "rest_io", "exc", ("iceberg.exceptions.RESTException",)),
    ("catalog_unavailable", "rest_io", "exc", ("org.apache.hc.", "Timeout")),
    ("catalog_unavailable", "rest_io", "exc", ("HttpHostConnectException",)),
    ("catalog_unavailable", "rest_io", "exc", ("NoHttpResponseException",)),

    # --- network
    ("network_transient", "unknown_host", "exc", ("UnknownHostException",)),
    ("network_transient", "connection_reset", "exc", ("Connection reset",)),
    ("network_transient", "connection_refused", "exc", ("java.net.ConnectException",)),
    ("network_transient", "connection_refused", "exc", ("Connection refused",)),
    ("network_transient", "socket_timeout", "exc", ("SocketTimeoutException",)),
    ("network_transient", "no_route", "exc", ("NoRouteToHostException",)),
)


def find(log: dict) -> dict[str, tuple[str, str]]:
    """Match the signatures against a log's error content.

    Args:
        log: collector.parse_log() output; `exceptions`, `error_classes` and
            `python_exc` are read.

    Returns:
        {error_code: (failure_mode, the text that matched)}, the first matching
        signature of each error code.
    """
    texts = [f"{e['class']}: {e['message']}" for e in (log.get("exceptions") or [])]
    conditions = log.get("error_classes") or []
    py = log.get("python_exc") or {}
    py_class = py.get("class") or ""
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
        elif kind == "py" and py_class.split(".")[-1].endswith(needles[0]):
            hit = f"{py_class}: {py.get('message') or ''}"
        if hit:
            found[code] = (mode, hit[:240])
    return found
