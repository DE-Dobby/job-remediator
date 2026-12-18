"""What each open-source project says it can throw, and how much of it the classifier knows.

The identifiers (error-condition names, exception class names) are read from the
projects' own source at pinned versions that the user fetched (docs/evaluation.md lists
them); this module only reads them. The table below maps a short identifier to the
remediator's error type and to whether a plain re-run can help. It is written by hand,
rule by rule, from each project's documentation and class hierarchy; nothing in it is
copied prose.

    expected   an error type of the remediator, or 'unknown': by design no type, the
               failure is deterministic code or data and the answer is to escalate
    rerun      'as_is' (a plain re-run can help), 'with_change' (a setting must move),
               'no' (it will fail again), 'depends'

A message template of the Spark catalog becomes a synthetic log line (placeholders
replaced by a fixed word) and goes through the same classifier a real log does. The
coverage report counts, per project: identifiers, those with an expected type, those the
classifier gives that type, those it calls something else, and the ones it leaves
`unknown` although the table says a type exists (the gaps to close).

Data: Apache Spark v4.3.0 error-conditions.json, Apache Iceberg 1.10.0 exceptions
(api module), PyIceberg 0.12.0 exceptions.py, Apache Airflow 3.1.0 airflow-core and
task-sdk exceptions.py (all Apache-2.0), Python's builtin exceptions at run time, and
short curated lists of Kubernetes reasons, Hadoop/S3A and JVM exception names.
"""
from __future__ import annotations

import builtins
import collections
import json
import functools
import os
import re

from remediator.jobtypes import airflow_task
from remediator.public_eval import judge as J

PINS = {"spark": ("apache/spark", "v4.3.0"), "iceberg": ("apache/iceberg", "apache-iceberg-1.10.0"),
        "pyiceberg": ("apache/iceberg-python", "pyiceberg-0.12.0"),
        "airflow": ("apache/airflow", "3.1.0")}

# (regex over the full name, expected type, rerun), first match wins; no match: non_resource
SPARK_RULES = (
    (r"^(PATH_NOT_FOUND|FAILED_READ_FILE\.FILE_NOT_EXIST|LOAD_DATA_PATH_NOT_EXISTS)$",
     "source_missing", "as_is"),
    (r"^(FAILED_READ_FILE\.(CANNOT_READ_FILE_FOOTER|PARQUET_COLUMN_DATA_TYPE_MISMATCH)"
     r"|CANNOT_MERGE_SCHEMAS|INCOMPATIBLE_DATA_FOR_TABLE|MALFORMED_RECORD_IN_PARSING"
     r"|PARQUET_CONVERSION_FAILURE)", "data_format", "no"),
    (r"^DATA_SOURCE_NOT_FOUND$", "dependency_missing", "no"),
    (r"^KRYO_BUFFER_OVERFLOW$", "serializer_buffer", "with_change"),
    # The name does not say JVM heap or native/container memory: only the JVM's own words
    # in the log do (collector `java_heap_space`), so by name alone a person decides.
    (r"^(AGGREGATE_OUT_OF_MEMORY|POINTER_ARRAY_OUT_OF_MEMORY"
     r"|CANNOT_LOAD_STATE_STORE\.HDFS_STORE_PROVIDER_OUT_OF_MEMORY)$", "unknown", "depends"),
    (r"(^AGGREGATE_OUT_OF_MEMORY|^INTERNAL_ERROR_MEMORY|OUT_OF_MEMORY$)", "heap", "with_change"),
    (r"^INTERNAL_ERROR_SHUFFLE", "shuffle_fetch", "with_change"),
    (r"^INTERNAL_ERROR_NETWORK", "network_transient", "as_is"),
    (r"^INTERNAL_ERROR_EXECUTOR", "executor_lost", "with_change"),
    (r"^FAILED_JDBC\.CONNECTION$", "network_transient", "as_is"),
)

# Java names, matched by their last name part (the classifier reads the whole class name)
JAVA = {
    # Iceberg api exceptions (the list is read from the source; this maps them)
    "CommitFailedException": ("commit_conflict", "as_is"),
    "CommitStateUnknownException": ("commit_state_unknown", "no"),
    "ValidationException": (None, "depends"),
    "NotAuthorizedException": ("auth_expired", "as_is"),
    "ForbiddenException": ("auth_expired", "depends"),
    "ServiceUnavailableException": ("commit_state_unknown", "depends"),
    "ServiceFailureException": ("commit_state_unknown", "depends"),
    "RESTException": ("catalog_unavailable", "as_is"),
    "NotFoundException": ("data_format", "no"),
    "UnknownHostException": ("network_transient", "as_is"),
    "ConnectException": ("network_transient", "as_is"),
    "SocketTimeoutException": ("network_transient", "as_is"),
    "NoRouteToHostException": ("network_transient", "as_is"),
    "ClassNotFoundException": ("dependency_missing", "no"),
    "NoClassDefFoundError": ("dependency_missing", "no"),
    "NoSuchMethodError": ("dependency_missing", "no"),
    "NoSuchFieldError": ("dependency_missing", "no"),
    "UnsupportedClassVersionError": ("dependency_missing", "no"),
    "AWSServiceThrottledException": ("s3_slowdown", "as_is"),
    "ParquetDecodingException": ("data_format", "no"),
    "FetchFailedException": ("shuffle_fetch", "with_change"),
    "ExecutorLostFailure": ("executor_lost", "with_change"),
    "SafeModeException": ("network_transient", "as_is"),
    "StandbyException": ("network_transient", "as_is"),
    "ConnectTimeoutException": ("network_transient", "as_is"),
    "AnalysisException": ("non_resource", "no"),
    "ParseException": ("non_resource", "no"),
    "SparkUpgradeException": ("non_resource", "no"),
    "ArithmeticException": ("non_resource", "no"),
    "NullPointerException": ("non_resource", "no"),
    "IllegalArgumentException": ("non_resource", "no"),
    "ClassCastException": ("non_resource", "no"),
}
# Iceberg exceptions that are not failures of a run (a normal answer to a question)
# (the review found the rest of the former list real failures: a request the caller did not
# handle, or a check that stops a change from being applied twice)
JAVA_NOT_FAILURES = {"CleanableFailure"}

PY = {
    "AirflowTaskTimeout": ("task_timeout", "no"), "AirflowSensorTimeout": ("task_timeout", "no"),
    "TimeoutExpired": ("task_timeout", "no"),
    "PermissionError": ("permission_denied", "no"),
    "ConnectionRefusedError": ("service_unreachable", "as_is"),
    "ReadTimeout": ("http_read_timeout", "as_is"),
    # Transient network failures the Python standard library names
    "ConnectionResetError": ("service_unreachable", "as_is"),
    "ConnectionAbortedError": ("service_unreachable", "as_is"),
    "BrokenPipeError": ("service_unreachable", "as_is"),
    "ConnectionError": ("service_unreachable", "as_is"),
    "TimeoutError": ("http_read_timeout", "as_is"),
    "TimeoutException": ("http_read_timeout", "as_is"),
    "ConnectTimeout": ("service_unreachable", "as_is"),
    "ServiceUnavailable": ("service_unreachable", "as_is"),
    "ServiceUnavailableError": ("catalog_unavailable", "as_is"),
    "NotAuthorizedError": ("auth_expired", "as_is"),
    "ForbiddenError": ("auth_expired", "depends"),
    "RESTError": ("catalog_unavailable", "as_is"),
    "CommitFailedException": ("commit_conflict", "as_is"),
    "CommitStateUnknownException": ("commit_state_unknown", "no"),
    "UpstreamTaskFailed": ("upstream_failure_reported", "no"),
    "SSHException": ("remote_command_failed", "depends"),
}
# Python/Airflow identifiers that are the framework talking, not a failure to judge
PY_NOT_FAILURES = {"AirflowSkipException", "AirflowRescheduleException", "AirflowSensorTimeout_",
                   "TaskDeferred", "DagRunAlreadyExists", "AirflowDagDuplicatedIdException",
                   "StopIteration", "StopAsyncIteration", "GeneratorExit", "KeyboardInterrupt",
                   "SystemExit", "BaseExceptionGroup", "ExceptionGroup", "Warning",
                   "AirflowClearedException", "AirflowProviderDeprecationWarning",
                   "RemovedInAirflow4Warning", "RemovedInAirflow3Warning",
                   # warnings are warnings unless a configuration promotes them to errors
                   "BytesWarning", "DeprecationWarning", "EncodingWarning", "FutureWarning",
                   "ImportWarning", "PendingDeprecationWarning", "ResourceWarning",
                   "RuntimeWarning", "SyntaxWarning", "UnicodeWarning", "UserWarning",
                   # control signals and records of Airflow, not failures of a run
                   "AirflowClusterPolicySkipDag", "DownstreamTasksSkipped",
                   "DagRunTriggerException", "FileSyntaxError", "ErrorType"}

K8S = {"OOMKilled": ("jvm_overhead", "with_change"), "Evicted": ("pod_evicted", "as_is"),
       "ImagePullBackOff": ("image_pull", "no"), "ErrImagePull": ("image_pull", "no"),
       "Unschedulable": ("pod_unschedulable", "no"), "Preempting": ("pod_evicted", "as_is"),
       "DeadlineExceeded": (None, "depends"), "CrashLoopBackOff": (None, "depends"),
       "ContainerCannotRun": (None, "no"), "CreateContainerConfigError": (None, "no"),
       "NodeLost": (None, "as_is"), "NodeNotReady": (None, "as_is"),
       "FailedScheduling": ("pod_unschedulable", "depends"), "FailedMount": (None, "depends"),
       "ErrImageNeverPull": ("image_pull", "no"), "InvalidImageName": ("image_pull", "no")}
S3A_HADOOP = ("AWSServiceThrottledException", "AWSBadRequestException", "AWSRedirectException",
              "AWSClientIOException", "AWSStatus500Exception", "AccessDeniedException",
              "FileNotFoundException", "UnknownHostException", "NoRouteToHostException",
              "ConnectException", "SocketTimeoutException", "ConnectTimeoutException",
              "SafeModeException", "StandbyException", "DiskErrorException",
              "ClosedChannelException", "EOFException", "InterruptedIOException",
              "FetchFailedException",
              "ExecutorLostFailure", "ClassNotFoundException", "NoSuchMethodError",
              "NoClassDefFoundError", "SSLException", "ParquetDecodingException")


def spark_conditions(path: str) -> list[dict]:
    """The names of Spark's error-conditions.json (a condition and 'NAME.SUB' for each
    sub-class) with their SQLSTATE and message template."""
    with open(os.path.join(path, "spark", "error-conditions.json"), encoding="utf-8") as f:
        d = json.load(f)
    out = []
    for name, v in d.items():
        out.append({"name": name, "sqlstate": v.get("sqlState"), "template": " ".join(v.get("message", []))})
        for sub, sv in (v.get("subClass") or {}).items():
            out.append({"name": f"{name}.{sub}", "sqlstate": v.get("sqlState"),
                        "template": " ".join(v.get("message", [])) + " " + " ".join(sv.get("message", []))})
    return out


def py_classes(text: str) -> list[str]:
    """Exception class names a Python source file defines (`class X(...Exception|Error...)`)."""
    return sorted(set(re.findall(r"^class (\w+)\(", text, re.M)))


def expected_spark(name: str) -> tuple[str, str]:
    for rx, typ, rerun in SPARK_RULES:
        if re.search(rx, name):
            return typ, rerun
    return "non_resource", "no"


def synth_line(item: dict) -> str:
    """A synthetic driver-log line for a Spark condition: placeholders become a fixed word."""
    msg = re.sub(r"<[^>]+>", "x", item["template"])
    return f"org.apache.spark.sql.AnalysisException: [{item['name']}] {msg}"


FQN = {"ConnectException": "java.net", "UnknownHostException": "java.net",
       "SocketTimeoutException": "java.net", "NoRouteToHostException": "java.net",
       "ConnectTimeoutException": "org.apache.hadoop.net", "StandbyException": "org.apache.hadoop.ipc",
       "SafeModeException": "org.apache.hadoop.hdfs.server.namenode",
       "AccessDeniedException": "org.apache.hadoop.fs.s3a", "FileNotFoundException": "java.io",
       "DiskErrorException": "org.apache.hadoop.util.DiskChecker$", "SSLException": "javax.net.ssl",
       "ClassNotFoundException": "java.lang", "NoClassDefFoundError": "java.lang",
       "NoSuchMethodError": "java.lang", "NoSuchFieldError": "java.lang",
       "UnsupportedClassVersionError": "java.lang", "ParquetDecodingException": "org.apache.parquet.io",
       "AWSServiceThrottledException": "org.apache.hadoop.fs.s3a", "FetchFailedException":
       "org.apache.spark.shuffle", "ClosedChannelException": "java.nio.channels",
       "EOFException": "java.io", "InterruptedIOException": "java.io",
       "AWSBadRequestException": "org.apache.hadoop.fs.s3a", "AWSRedirectException":
       "org.apache.hadoop.fs.s3a", "AWSClientIOException": "org.apache.hadoop.fs.s3a",
       "AWSStatus500Exception": "org.apache.hadoop.fs.s3a"}


def classify_java(name: str, message: str = "") -> str:
    """The classifier's answer for a JVM exception as the driver would log it, with the
    package it lives in (Iceberg's api exceptions unless FQN says otherwise)."""
    pkg = FQN.get(name, "org.apache.iceberg.exceptions")
    pkg = pkg + name if pkg.endswith("$") else f"{pkg}.{name}"
    line = f'Exception in thread "main" {pkg}: {message or "failure"}'
    return J.judge(line)["error_code"]


def classify_py(name: str, message: str = "failure") -> str:
    ev = {"task": {"failed": True, "exceptions": [{"class": name, "message": message}],
                   "exception": name, "message": message, "error_lines": []}}
    return airflow_task.classify(ev)["error_code"]


def _row(ident: str, expected: str | None, got: str, rerun: str, project: str) -> dict:
    return {"id": ident, "expected": expected, "got": got, "rerun": rerun, "project": project}


def review() -> dict[tuple[str, str], dict]:
    """The cross-review's decisions (catalog_review.csv): per (project, id) the type and
    re-run answer that were settled, whether the reviewer's proposal was adopted or
    rejected, why, and the reviewer's source URL. Rows the review does not list were
    agreed with."""
    import csv
    path = os.path.join(os.path.dirname(__file__), "catalog_review.csv")
    with open(path, encoding="utf-8", newline="") as f:
        return {(r["project"], r["id"]): r for r in csv.DictReader(f)}


@functools.lru_cache(maxsize=1)
def unsure() -> set[tuple[str, str]]:
    """The entries the second reader could not settle (catalog_unsure.csv)."""
    import csv
    path = os.path.join(os.path.dirname(__file__), "catalog_unsure.csv")
    with open(path, encoding="utf-8", newline="") as f:
        return {(r["project"], r["id"]) for r in csv.DictReader(f)}


def apply_review(rows: list[dict]) -> list[dict]:
    """Put the review into the rows: the settled expectation, and for every row how it was
    reviewed (`agreed`, `adopted`, `rejected`, or `needs-evidence` for the low-confidence
    ones nobody could settle) with the reviewer's URL."""
    decided = review()
    for r in rows:
        d = decided.get((r["project"], r["id"]))
        r["review"], r["evidence"] = "agreed", ""
        if d:
            r["review"], r["evidence"] = d["decision"], d["evidence_url"]
            if d["decision"] == "adopted":
                r["expected"], r["rerun"] = d["type"], d["rerun"]
            else:       # rejected: the reviewer's proposal was looser than the current answer
                r["rerun"] = "depends" if r["rerun"] == "as_is" else r["rerun"]
        elif (r["project"], r["id"]) in unsure():
            # the second reader could not settle it: escalate or depend until there is
            # evidence, never a plain re-run
            r["review"] = "needs-evidence"
            r["rerun"] = r["rerun"] if r["rerun"] == "no" else "depends"
    return rows


def build(path: str) -> list[dict]:
    """Every identifier of every project, with the expected type and the classifier's."""
    rows: list[dict] = []
    for it in spark_conditions(path):
        exp, rerun = expected_spark(it["name"])
        got = J.judge(synth_line(it))["error_code"]
        rows.append(_row(it["name"], exp, got, rerun, "spark-error-conditions"))
    ice = sorted(f[:-5] for f in os.listdir(os.path.join(path, "iceberg")) if f.endswith(".java"))
    for n in ice:
        if n in JAVA_NOT_FAILURES:
            rows.append(_row(n, "not_a_failure", "not_a_failure", "no", "iceberg-java"))
            continue
        exp, rerun = JAVA.get(n, (None, "depends"))
        rows.append(_row(n, exp, classify_java(n), rerun, "iceberg-java"))
    for proj, files in (("pyiceberg", ["pyiceberg/exceptions.py"]),
                        ("airflow", ["airflow/exceptions-3.1.0.py", "airflow/sdk-exceptions-3.1.0.py"])):
        names: set[str] = set()
        for fn in files:
            with open(os.path.join(path, fn), encoding="utf-8") as f:
                names |= set(py_classes(f.read()))
        for n in sorted(names):
            if n in PY_NOT_FAILURES:
                rows.append(_row(n, "not_a_failure", "not_a_failure", "no", proj))
                continue
            exp, rerun = PY.get(n, ("unknown", "no") if n.endswith(("Error", "Exception"))
                                and n not in PY else (None, "depends"))
            rows.append(_row(n, exp, classify_py(n), rerun, proj))
    for n in sorted(x for x in dir(builtins) if isinstance(getattr(builtins, x), type)
                    and issubclass(getattr(builtins, x), BaseException)):
        if n in PY_NOT_FAILURES:
            rows.append(_row(n, "not_a_failure", "not_a_failure", "no", "python-builtins"))
            continue
        exp, rerun = PY.get(n, ("unknown", "no"))
        rows.append(_row(n, exp, classify_py(n), rerun, "python-builtins"))
    for n, (exp, rerun) in K8S.items():
        got = _k8s(n)
        rows.append(_row(n, exp, got, rerun, "kubernetes-reasons"))
    for n in S3A_HADOOP:
        exp, rerun = JAVA.get(n, (None, "depends"))
        rows.append(_row(n, exp, classify_java(n), rerun, "hadoop-s3a-jvm"))
    return apply_review(rows)


def _k8s(reason: str) -> str:
    """The classifier's answer for a pod that ended with this reason (driver or executors)."""
    ev = J.evidence("")
    pod = {"pod_name": "p", "executor_id": "1", "role": "executor", "exit_code": 137,
           "reason": reason}
    if reason in ("Evicted", "Preempting"):
        pod = {**pod, "pod_reason": "Evicted"}
    if reason in ("ImagePullBackOff", "ErrImagePull", "ErrImageNeverPull", "InvalidImageName"):
        pod = {**pod, "phase": "Pending", "waiting_reason": reason}
    if reason in ("Unschedulable", "FailedScheduling"):
        pod = {**pod, "phase": "Pending", "unschedulable": "0/3 nodes are available"}
    ev["executors"] = [pod]
    ev["oom_killed"] = [pod] if reason == "OOMKilled" else []
    from remediator.jobtypes.spark import JOB_TYPE
    return JOB_TYPE.classify(ev)["error_code"]


def _allows(code: str) -> bool:
    """True when the bundled rules re-run (retry, retry_after or adjust) for this type."""
    rs = [r for r in J.ruleset()["rules"] if r["error_code"] == code]
    return bool(rs) and rs[0]["action"] != "escalate"


def report(rows: list[dict]) -> dict:
    """Coverage per project and, over all of them, precision and recall per type."""
    from remediator.public_eval.evaluate import share
    out: dict = {"projects": {}, "types": {}}
    by = collections.defaultdict(list)
    for r in rows:
        by[r["project"]].append(r)
    for proj, rs in by.items():
        typed = [r for r in rs if r["expected"] not in (None, "not_a_failure", "unknown", "non_resource")]
        gaps = [r for r in rs if r["expected"] is None]
        # The safety side: of the identifiers whose settled answer is "a re-run will not
        # help, or only after a check" (no / depends), how many does the rule for the type
        # the classifier gives still allow a re-run of?
        stop = [r for r in rs if r["rerun"] in ("no", "depends")
                and r["expected"] != "not_a_failure"]
        out["projects"][proj] = {
            "identifiers": len(rs),
            "stop_answers": len(stop),
            "rerun_allowed_where_the_answer_is_stop": share(
                sum(_allows(r["got"]) for r in stop), len(stop)),
            "not_failures": sum(r["expected"] == "not_a_failure" for r in rs),
            "no_type_exists": len(gaps),
            "typed": len(typed),
            "typed_recognised": share(sum(r["got"] == r["expected"] for r in typed), len(typed)),
            "typed_left_unknown": share(sum(r["got"] == "unknown" for r in typed), len(typed)),
            "deterministic_or_unknown_by_design": share(
                sum(r["got"] == r["expected"] for r in rs if r["expected"] in ("unknown", "non_resource")),
                sum(r["expected"] in ("unknown", "non_resource") for r in rs)),
            "typed_missed": [f"{r['id']}->{r['got']} (expected {r['expected']})"
                             for r in typed if r["got"] != r["expected"]][:40],
            "no_type_examples": [r["id"] for r in gaps][:30]}
    real = [r for r in rows if r["expected"] not in (None, "not_a_failure")]
    called = collections.Counter(r["got"] for r in real)
    for t in sorted({r["expected"] for r in real} | set(called)):
        tp = sum(r["got"] == t and r["expected"] == t for r in real)
        out["types"][t] = {"precision": share(tp, called[t]),
                           "recall": share(tp, sum(r["expected"] == t for r in real))}
    return out


# ----------------------------------------------------------------- the reviewable table

_WHY = {
    "spark-error-conditions": "a Spark query/analysis/config error condition: deterministic, the same plan fails the same way",
    "iceberg-java": "Iceberg's own exception class; type follows its name and the REST/commit contract",
    "pyiceberg": "PyIceberg mirrors the Java exception of the same name",
    "airflow": "Airflow's exception: framework or configuration error, deterministic for the run",
    "python-builtins": "Python builtin: a code error is deterministic; a connection or timeout error is transient",
    "kubernetes-reasons": "Kubernetes pod or container reason, from the Kubernetes documentation",
    "hadoop-s3a-jvm": "Hadoop, S3A or JVM exception class named in Spark job logs",
}
_CONF = {"as_is": "medium", "with_change": "medium", "depends": "low", "no": "high"}


def export_map(rows: list[dict]) -> str:
    """The expected mapping as CSV for another reader to check.

    Columns: project, id, our_type (empty: the taxonomy has none yet), rerun, provenance,
    confidence, reason, classifier_says, review, evidence_url. An entry was first written
    by the agent from the project's source and documentation and its own knowledge, not
    copied from a published mapping (the project and version are in PINS and in docs);
    where unsure it chose the conservative answer (no blind re-run: 'no' or 'depends',
    and never 'as_is' for anything that may already have written output). `review` says
    what a second reader did with it: `agreed`, `adopted` (the reviewer's proposal now
    stands) or `rejected` (it was looser and was not taken), with the reviewer's source
    in evidence_url; `needs-evidence` marks a low-confidence entry nobody could settle.
    Provenance is `codex-reviewed` for the first three, `needs-evidence` for the last.
    """
    import csv
    import io
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["project", "id", "our_type", "rerun", "provenance", "confidence", "reason",
                "classifier_says", "review", "evidence_url"])
    for r in rows:
        exp = r["expected"] or ""
        conf = _CONF.get(r["rerun"], "low") if exp not in ("", "unknown", "non_resource") \
            else "high" if exp in ("unknown", "non_resource", "not_a_failure") else "low"
        why = _WHY.get(r["project"], "")
        if r["project"] == "spark-error-conditions" and exp not in ("", "non_resource"):
            why = f"a Spark error condition whose name states its cause: {exp}"
        if exp == "":
            why = "no type in the taxonomy yet; escalate until one exists"
        review_ = r.get("review", "")
        if review_ == "needs-evidence":
            conf = "low"
            if "OUT_OF_MEMORY" in r["id"] and exp == "unknown":
                why = ("the name does not say JVM heap or native/container memory: escalate "
                       "unless the log has 'Java heap space' or 'GC overhead limit exceeded'")
        prov = {"needs-evidence": "needs-evidence", "": "agent-judged"}.get(review_, "codex-reviewed")
        w.writerow([r["project"], r["id"], exp, r["rerun"], prov, conf, why, r["got"], review_,
                    r.get("evidence", "")])
    return buf.getvalue()


if __name__ == "__main__":
    import sys
    sys.stdout.write(export_map(build(sys.argv[1])))
