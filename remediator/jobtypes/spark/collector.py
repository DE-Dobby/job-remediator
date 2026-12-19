"""Collect failure signals for a SparkApplication from outside the job.

Four sources:
    SparkApplication CR   final state, errorMessage, config snapshot
    executor/driver pods  terminated.reason / exitCode (137 vs 52)
    driver log            exceptions and their messages
    History Server REST   failed stage shape, executor peaks, failed SQL plan

A job that did not fail but ran past its deadline (collect(..., signal="timeout")) is
still alive, so a fifth source is read while it is: the driver's own REST API, for the
stages that are running now (live_signals). stop() then deletes the SparkApplication.

The cluster is reached through remediator/kube.py (the Kubernetes Python client, one
timeout per request). Jobs may run in several namespaces (REMEDIATOR_NAMESPACE): a unit
in the first one is named by its SparkApplication's name, a unit in another one by
`<namespace>/<name>`. An attempt's SparkApplication is found by the labels it was
submitted with (run_labels, label_manifest), and by its name prefix if it has none.
What is left of attempts that are done with is deleted by units() and delete_unit()
(`remediator cleanup`).

CLI: python -m remediator.cli collect <app-name>
"""
from __future__ import annotations

import datetime
import hashlib
import http.client
import json
import logging
import re
import statistics
import time
import urllib.request

import yaml

from remediator import config, kube
from remediator.errors import JobNotFound, SourceUnavailable
from remediator.graph import plan
from remediator.jobtypes.spark import patterns

_LOG = logging.getLogger(__name__)


def _exited(log: str, code: int) -> bool:
    """True if the log says a process "exited with code N" (a Standalone executor)."""
    return re.search(rf"exited with (?:code|status) {code}\b", log) is not None
# Labels an attempt's SparkApplication and its pods are submitted with. RUN_LABEL and
# ATTEMPT_LABEL together select one attempt; JOB_LABEL is for whoever reads the cluster.
JOB_LABEL = "remediator/job"
RUN_LABEL = "remediator/run"
ATTEMPT_LABEL = "remediator/attempt"
# The spark-operator's own label on the driver and executor pods of a SparkApplication
APP_LABEL = "sparkoperator.k8s.io/app-name"
LOG_TAIL = 4000          # max driver log lines to read
EXCERPT_MAX = 40000      # max stored log excerpt length

# Spark error classes are logged as [DIVIDE_BY_ZERO]. Matched by pattern, not a list.
ERROR_CLASS_RE = re.compile(r"\[([A-Z][A-Z0-9_.]{3,})\]")
JSON_CLASS_RE = re.compile(r'"errorClass":\s*"([^"]+)"')
# Every JVM failure is logged in this form
# a task that died of a JVM OutOfMemoryError in an executor (not the driver's own)
LOST_TASK_OOM = re.compile(r"Lost task [\d.]+ in stage [\d.]+ \(TID \d+\) \([^)]*executor \w+\): "
                           r"java\.lang\.OutOfMemoryError")
EXC_RE = re.compile(r"((?:[a-z][\w]*\.)+[A-Z]\w*(?:Exception|Error|Throwable)): ([^\n\\\"]{1,400})")
# A PythonException message stops at 'Traceback ...'. The real exception is the last
# traceback line, `<module.path.>Name: message` (e.g. numpy ..._ArrayMemoryError).
# py4j's wrapper around the Java exception a PySpark call died with
PY4J_RE = re.compile(r"^\s{0,4}(?:[\w.]+\.)?Py4JJavaError: ")
PY_EXC_RE = re.compile(r"^\s{0,4}((?:[\w.]+\.)?_?\w*(?:Error|Exception))(?::\s*(.*))?$")
# Logged as consequences, not causes
ERROR_CLASS_IGNORE = ("INTERNAL_ERROR",)
GENERIC_MSGS = ("cancelled because SparkContext was shut down",
                "cancelled as part of cancellation of all jobs",
                "Job aborted due to stage failure")
NON_RESOURCE_EXC = ("AnalysisException", "ParseException", "ArithmeticException",
                    "NumberFormatException", "FileNotFoundException")
# Their presence in the plan means a Python process held the memory
PYTHON_OPS = ("MapInPandas", "ArrowEvalPython", "BatchEvalPython", "FlatMapGroupsInPandas",
              "AggregateInPandas", "MapInArrow", "WindowInPandas")

# SparkApplication states in which the driver has ended (spark-operator's
# ApplicationStateType). In any other state the job may still be running.
ENDED_STATES = ("COMPLETED", "FAILED", "SUBMISSION_FAILED", "FAILING", "SUCCEEDING")
# Plan nodes of a query that writes (Spark's V1 and V2 write commands). Only whether one
# is running is kept: the node's own text can name a table or a path.
WRITE_OPS = ("AppendData", "OverwriteByExpression", "OverwritePartitionsDynamic",
             "ReplaceData", "WriteDelta", "InsertIntoHadoopFsRelationCommand",
             "InsertIntoHiveTable", "SaveIntoDataSourceCommand", "CreateTableAsSelect",
             "ReplaceTableAsSelect", "WriteFiles")
# What the driver logs when a commit starts and when it is over. A start with no end
# after it is a commit that is still going on. Names from source, not from a cluster:
#   Iceberg SparkWrite            "Committing <op> with N new data files to table <t>",
#                                 then "Committed in <n> ms"; SnapshotProducer
#                                 "Committed snapshot <id> (<op>)"
#   Spark FileFormatWriter        "Start to commit write Job <uuid>.", then
#                                 "Write Job <uuid> committed. Elapsed time: <n> ms."
#   Spark WriteToDataSourceV2Exec "... is committing.", then "... committed."
COMMIT_START = ((re.compile(r"Committing .{0,200}to table "), "table_commit"),
                (re.compile(r"Start to commit write Job "), "file_commit"),
                (re.compile(r" is committing\."), "table_commit"))
COMMIT_END_RE = re.compile(r"Committed in \d+ ms|Committed snapshot |Write Job \S+ committed"
                           r"| committed\.|[Aa]borting (?:commit|job|write)| aborted\.")
LIVE_STAGES = 5          # active stages looked at in detail
# Did the attempt write? (write_evidence). A query's plan nodes say whether it writes
# and how:
#   STAGED_WRITES    Spark's V2 writes. Rows reach the target only from the tasks of the
#                    query's last stage and the commit after it; nothing is changed on
#                    the driver before that stage.
#   V1_FILE_WRITE    a file write. The same holds in mode Append or ErrorIfExists only:
#                    Overwrite deletes the old files on the driver before any stage runs.
#   NO_WRITE_COMMANDS  commands that change no table and no path, and those that only
#                    create a namespace or an empty table: they write no rows, and a
#                    re-run repeats them harmlessly (IF NOT EXISTS) or fails at them
#                    before it writes anything. A table created with its rows (CTAS) is
#                    a write.
# Any other command, and any node whose name starts like a write, is taken as writing
# from the moment its query starts.
STAGED_WRITES = ("AppendData", "OverwriteByExpression", "OverwritePartitionsDynamic",
                 "ReplaceData", "WriteDelta")
V1_FILE_WRITE = "InsertIntoHadoopFsRelationCommand"
V1_ARGS_RE = re.compile(r"^\(\d+\) Execute " + V1_FILE_WRITE + r"\b.*?^Arguments: ([^\n]*)",
                        re.M | re.S)
NO_WRITE_COMMANDS = ("CreateViewCommand", "SetCommand", "ExplainCommand", "CacheTableCommand",
                     "UncacheTableCommand", "SetCatalogAndNamespace",
                     "CreateNamespace", "CreateTable", "CreateDatabaseCommand",
                     "CreateTableCommand", "CreateDataSourceTableCommand")
NO_WRITE_NODES = ("WriteFiles", "AppendColumns", "AppendColumnsWithObject")
WRITE_WORD_RE = re.compile(r"^(?:Atomic)?(?:Write|Insert|Append|Overwrite|Replace|Delete|Update|"
                           r"Merge|Create|Drop|Alter|Truncate|Save|Call|Rename|Load|Refresh|"
                           r"Add|Set)")
# Stages of an action that writes by itself, outside Spark's writers (their name is the
# call site: "foreachPartition at job.py:12", "saveAsTextFile at ...").
SIDE_EFFECT_STAGE_RE = re.compile(r"^(?:foreach\w*|saveAs\w*) at |SparkHadoopWriter")
COMMITTED_RE = re.compile(r"Committed in \d+ ms|Committed snapshot |Write Job \S+ committed"
                          r"| committed\.")
# Adaptive execution runs every stage below the last one (a shuffle, a broadcast) from
# its own thread, and Spark names a stage after the call that submitted it. The stage
# that writes is submitted by the action itself ("save at ...", "append at ..."). Names
# as Spark 4.1.4 gives them on the cluster.
MATERIALIZE_STAGE_RE = re.compile(r"withThreadLocalCaptured")
SQL_PAGE, SQL_MAX_PAGES = 200, 10        # SQL executions read per request, and at most
# Why a re-run was allowed or refused, by the code write_evidence() gives (the sentence
# goes into decision.reason, the code into decision.rerun_evidence).
WRITE_WHY = {
    "no_write_query": "no query that writes was started",
    "write_stage_not_started": "the query that writes failed before its write stage started",
    "write_completed": "a query that writes completed",
    "commit_logged": "the driver log shows a commit that finished",
    "command_ran": "a command that may change a table or a path was started",
    "write_stage_started": "the write stage of a query that writes had started",
    "side_effect_stage": "a stage ran an action that writes by itself (foreach, saveAs)",
    "output_recorded": "a stage recorded written output",
    "commit_started": "the driver log shows a commit that was started",
    "no_history": "the History Server has no record of what the attempt ran",
    "event_log_incomplete": "the attempt's event log is not complete",
    "executions_missing": "the list of the attempt's queries is not complete",
    "jobs_missing": "a job or stage of the query that writes is not on record",
}
STOP_TIMEOUT_S = 120     # how long stop() waits for the job and its pods to be gone
STOP_POLL_S = 2.0
# States a SparkApplication does not leave again. FAILING and SUCCEEDING are on their
# way to one: the driver has ended, the operator has not finished with it.
FINAL_STATES = ("COMPLETED", "FAILED", "SUBMISSION_FAILED")


# ---------------------------------------------------------------- the cluster

def _read(what: str, call, default, strict: bool = False):
    """Answer a read of the cluster, or `default` when the API server refused it or
    did not answer in time. The reason is logged: to the caller the object is then not
    there, as it was when a failed `kubectl` printed nothing.

    Args:
        strict: raise SourceUnavailable instead. A judgment asks this way: "the cluster
            did not answer" must not be read as "there is no such job" or "it had no
            pods".
    """
    try:
        return call()
    except (kube.KubeError, kube.KubeSetupError) as exc:
        if strict:
            raise SourceUnavailable(f"{what}: {exc}") from exc
        if isinstance(exc, kube.KubeSetupError):
            raise
        _LOG.warning("%s: %s", what, exc)
        return default


def split_name(app_name: str) -> tuple[str | None, str]:
    """Split a unit name into (namespace, SparkApplication name); the namespace is None
    for a bare name."""
    ns, slash, name = app_name.partition("/")
    return (ns, name) if slash else (None, app_name)


def unit_name(namespace: str, name: str) -> str:
    """Name a SparkApplication as a unit: its name alone in the first configured
    namespace, `<namespace>/<name>` in any other."""
    return name if namespace == config.NAMESPACES[0] else f"{namespace}/{name}"


def locate(app_name: str, strict: bool = False) -> tuple[str, dict] | None:
    """Return (namespace, SparkApplication) for a unit name, or None if there is none.
    A bare name is looked for in every configured namespace, in their order.

    Args:
        strict: raise kube.KubeError when the cluster could not be asked, instead of
            taking the unit as not there; 'source' raises SourceUnavailable for it.
    """
    ns, name = split_name(app_name)
    for n in ((ns,) if ns else config.NAMESPACES):
        if strict == "source":
            cr = _read(f"SparkApplication {n}/{name}",
                       lambda n=n: kube.client().get_app(n, name), None, strict=True)
        elif strict:
            cr = kube.client().get_app(n, name)
        else:
            cr = _read(f"SparkApplication {n}/{name}",
                       lambda n=n: kube.client().get_app(n, name), None)
        if cr:
            return n, cr
    return None


def nodes() -> list[dict]:
    """Return the cluster's nodes; none if they could not be read."""
    return _read("nodes", lambda: kube.client().list_nodes(), [])


# ---------------------------------------------------------------- labels

def label_value(text: str) -> str:
    """Make a string a valid label value: at most 63 of [A-Za-z0-9_.-], starting and
    ending with a letter or digit."""
    return re.sub(r"[^A-Za-z0-9_.-]", "-", text)[:63].strip("-_.")


def run_labels(job: str, identity: tuple, attempt: int) -> dict:
    """Return the labels of one attempt's SparkApplication.

    A scheduler's run id is no label value (an Airflow run id holds ':' and '+'), so
    the run is named by a hash of its whole identity.

    Args:
        identity: everything that names the run but the attempt number.
    """
    token = hashlib.sha1("\x1f".join(identity).encode()).hexdigest()[:16]
    return {JOB_LABEL: label_value(job), RUN_LABEL: token, ATTEMPT_LABEL: str(attempt)}


def label_manifest(manifest: str, labels: dict) -> str:
    """Add labels to a SparkApplication manifest (YAML text): on the object, and on its
    driver and executor pods. Labels the manifest sets itself are kept. Text that is not
    one SparkApplication is returned unchanged."""
    try:
        doc = yaml.safe_load(manifest)
    except yaml.YAMLError:
        return manifest
    if not isinstance(doc, dict) or doc.get("kind") != "SparkApplication":
        return manifest
    meta = doc.setdefault("metadata", {})
    meta["labels"] = {**labels, **(meta.get("labels") or {})}
    spec = doc.setdefault("spec", {})
    for side in ("driver", "executor"):
        part = spec.setdefault(side, {})
        part["labels"] = {**labels, **(part.get("labels") or {})}
    return yaml.safe_dump(doc, sort_keys=False)


def history(path: str):
    """GET a Spark History Server REST path, or None if it is unreachable."""
    try:
        with urllib.request.urlopen(f"{config.HISTORY_URL}/{path}", timeout=10) as r:
            return json.load(r)
    except (OSError, http.client.HTTPException, json.JSONDecodeError):
        # OSError covers URLError, timeouts and refused or reset connections; a proxy in
        # front of a History Server that is down closes the connection without an answer
        return None


def pod_signal(pod: dict) -> dict:
    """Reduce a pod object to its role, exit code and termination reason.

    exitCode is what separates 137 (kernel OOM kill) from 52 (JVM OutOfMemoryError).
    """
    status = pod.get("status", {})
    cs = (status.get("containerStatuses") or [{}])[0]
    term = cs.get("state", {}).get("terminated") or cs.get("lastState", {}).get("terminated") or {}
    labels = pod.get("metadata", {}).get("labels", {})
    conds = {c.get("type"): c for c in (status.get("conditions") or [])}
    sched = conds.get("PodScheduled") or {}
    disrupted = conds.get("DisruptionTarget") or {}
    return {
        "pod_name": pod["metadata"]["name"],
        "executor_id": labels.get("spark-exec-id") or labels.get("spark-role", "driver"),
        "role": labels.get("spark-role", ""),
        "exit_code": term.get("exitCode"),
        "reason": term.get("reason"),
        # A pod that never ran or was taken away has no exit code to read. These say
        # why: Pending, the kubelet's own reason ('Evicted'), why the container waits
        # ('ImagePullBackOff'), the scheduler's refusal, and who disrupted it.
        "phase": status.get("phase"),
        "node": (pod.get("spec") or {}).get("nodeName"),     # where it ran (graph: occurred_on)
        "pod_reason": status.get("reason"),
        "pod_message": (status.get("message") or "")[:300] or None,
        "waiting_reason": (cs.get("state", {}).get("waiting") or {}).get("reason"),
        "unschedulable": ((sched.get("message") or "unschedulable")[:300]
                          if sched.get("status") == "False"
                          and sched.get("reason") == "Unschedulable" else None),
        "disruption": disrupted.get("reason") if disrupted.get("status") == "True" else None,
    }


def python_exception(lines: list[str]) -> dict:
    """Return the real Python exception from the last line of a traceback.

    A PythonException message is truncated at 'Traceback (most recent call last):',
    leaving only the wrapper name, so the traceback body has to be read.

    Args:
        lines: driver log lines.

    Returns:
        {"class": ..., "message": ...}, or {} if no traceback was found.
    """
    out: dict = {}
    in_tb = False
    for line in lines:
        if "Traceback (most recent call last)" in line:
            in_tb, out = True, {}
            continue
        if not in_tb:
            continue
        stripped = line.strip()
        # The body is 'File "..."' lines and their source lines. Skip them.
        if stripped.startswith('File "') or not stripped:
            continue
        m = PY_EXC_RE.match(line)
        if m:
            # The first traceback is the cause; a later py4j one is its consequence.
            return {"class": m.group(1), "message": (m.group(2) or "").strip()[:300]}
        if line.startswith(("\tat ", "        at ", "26/", "25/")):
            in_tb = False
    return out


def failing_exception(lines: list[str]) -> dict:
    """Return the exception that ended the driver, or {} if the log does not show one.

    A log holds many exceptions that failed nothing: a library probing for an optional
    class at INFO, a task retried, a commit retried. The one that ended the job is the
    one the driver process died with:

        PySpark   the last `...Py4JJavaError: An error occurred while calling ...`; the
                  wrapper says nothing, the Java exception is on the next line (`: cls: msg`)
        JVM       the last `Exception in thread "main" cls: msg`

    Args:
        lines: driver log lines.

    Returns:
        {"class": ..., "message": ...}, or {}.
    """
    out: dict = {}
    for i, line in enumerate(lines):
        if PY4J_RE.match(line) and i + 1 < len(lines) and lines[i + 1].startswith(": "):
            m = EXC_RE.search(lines[i + 1])
        elif line.startswith('Exception in thread "main" '):
            m = EXC_RE.search(line)
        else:
            continue
        if m:
            out = {"class": m.group(1), "message": m.group(2).strip()[:300]}
    return out


def driver_log(driver_pod: str, namespace: str | None = None, strict: bool = False) -> str:
    """Return the last LOG_TAIL lines of a driver pod's log; '' if it cannot be read.
    With `strict`, a log that could not be asked for raises SourceUnavailable; a pod
    that is not there, or never started, still has the empty log."""
    namespace = namespace or config.NAMESPACES[0]
    try:
        return kube.client().pod_log(namespace, driver_pod, LOG_TAIL)
    except kube.KubeError as exc:
        # 404: there is no such pod; 400: its container never started. Neither has a log.
        if exc.status not in (400, 404):
            if strict:
                raise SourceUnavailable(
                    f"log of pod {namespace}/{driver_pod}: {exc}") from exc
            _LOG.warning("log of pod %s/%s: %s", namespace, driver_pod, exc)
        return ""


def log_signals(driver_pod: str, namespace: str | None = None) -> dict:
    """Read a driver pod's log and extract its error content. See parse_log()."""
    return parse_log(driver_log(driver_pod, namespace))


def parse_log(log: str) -> dict:
    """Extract the error content from a driver log's text.

    JVM failures are matched with EXC_RE, Spark 4 query errors come from the JSON
    log's errorClass. Every flag in the result is derived from that content.

    The flags here are the memory and shuffle signals. Failure types that are told
    apart by exception name alone (patterns.py) are not flagged here: the classifier
    reads them from `exceptions`, `error_classes` and `python_exc`, so a failure stored
    before a pattern existed is still found when it is re-classified.

    Args:
        log: the driver log.

    Returns:
        Exception list, error class and text, and the derived boolean signals.
    """
    lines = log.splitlines()

    # 1) exception classes and messages
    seen, exceptions = set(), []
    for cls, msg in EXC_RE.findall(log):
        key = (cls, msg[:80])
        if key in seen:
            continue
        seen.add(key)
        exceptions.append({"class": cls, "message": msg.strip()[:300]})
        if len(exceptions) >= 10:
            break

    # 2) error classes (JSON errorClass first, then [UPPER_SNAKE])
    classes = [c for c in JSON_CLASS_RE.findall(log) + ERROR_CLASS_RE.findall(log)
               if not c.startswith(ERROR_CLASS_IGNORE)]
    error_classes = list(dict.fromkeys(classes))

    def in_msg(*needles: str) -> bool:
        return any(n in e["message"] for n in needles for e in exceptions)

    def in_class(*needles: str) -> bool:
        return any(n in e["class"] for n in needles for e in exceptions)

    def generic(e: dict) -> bool:
        return any(g in e["message"] for g in GENERIC_MSGS)

    # The exception the driver died with, when the log shows it and it says something.
    # Otherwise the first one that is not a consequence ('SparkContext was shut down' is
    # logged before the executor OOM that caused it).
    failing = failing_exception(lines)
    primary = (failing if failing and not generic(failing)
               else next((e for e in exceptions if not generic(e)),
                         exceptions[0] if exceptions else {}))
    py_exc = python_exception(lines)
    return {
        "exceptions": exceptions,
        "error_classes": error_classes,
        # The PythonException wrapper carries no content; use the traceback's exception.
        "error_class": (error_classes[0] if error_classes
                        else py_exc.get("class") if py_exc and primary.get("class", "")
                        .endswith("PythonException")
                        else primary.get("class")),
        "error_text": (py_exc.get("message") if py_exc and primary.get("class", "")
                       .endswith("PythonException")
                       else primary.get("message")),
        # What the driver process died with ({} if the log does not show it), and that
        # exception with its causes: what a failure detected by name is classified from
        "failing_exception": failing,
        "failing_chain": patterns.failing_chain(lines),
        # --- derived from the content above ---
        "python_exc": py_exc,
        # An exception name ending in MemoryError means Python ran out of memory
        # (numpy raises _ArrayMemoryError, pyarrow MemoryError; both are subclasses).
        "python_memory_error": py_exc.get("class", "").endswith("MemoryError"),
        "jvm_oom": in_class("OutOfMemoryError"),
        # Off-heap, not heap. The exit code is 52 either way, so only content tells them apart.
        "offheap_alloc": in_class("OutOfDirectMemoryError",
                                  "arrow.memory.OutOfMemoryException")
        or in_msg("Failure allocating buffer", "of direct memory"),
        "gc_overhead": in_msg("GC overhead limit exceeded"),
        "broadcast_build": in_msg("Not enough memory to build and broadcast",
                                  "Could not execute broadcast", "Cannot broadcast"),
        "max_result_size": in_msg("maxResultSize"),
        # The JVM's and Hadoop's wording of a full disk: POSIX errno text, and the Windows
        # one Hadoop passes on unchanged (ERROR_DISK_FULL: Hadoop on Windows, Loghub
        # Hadoop's "disk full" runs).
        "no_space": in_msg("No space left on device", "There is not enough space on the disk"),
        # YARN gave up on the node the container ran on (ContainerExitStatus.ABORTED,
        # exit status -100): the container was never told to stop, the machine is gone.
        "node_lost": "released on a *lost* node" in log,
        "s3_pool": in_msg("Timeout waiting for connection from pool"),
        "kryo_buffer": in_msg("Kryo serialization failed"),
        "fetch_failed": in_class("FetchFailed") or in_msg("FetchFailed"),
        "heartbeat_timeout": in_msg("heartbeat timed out"),
        # Spark's name for a task lost with its executor (TaskFailedReason): the reason
        # that follows it says why, and the memory branches read that first
        "executor_lost_failure": in_msg("ExecutorLostFailure"),
        "broadcast_timeout": bool(re.search(r"Could not execute broadcast in \d+ secs", log)),
        # Kernel and JVM exits leave no exception; only the driver's notice line.
        # YARN and Kubernetes say "exit code N"; a Standalone worker says "Command exited
        # with code N" (ExecutorRunner), in the driver's lost-task warning as well
        "exit137": "exit code 137" in log or _exited(log, 137),
        "exit52": "exit code 52" in log or _exited(log, 52) or bool(LOST_TASK_OOM.search(log)),
        # For the non_resource branch: an error class with no memory signal
        "non_resource_class": error_classes[0] if error_classes else None,
        # A bare JVM exception name needs a whitelist: calling an unrecognised one
        # "not a resource problem" would drop it from the queue a human should review.
        "non_resource_exception": next(
            (e for e in NON_RESOURCE_EXC if primary.get("class", "").endswith(e)), None),
        "first_error": (f"{primary.get('class')}: {primary.get('message')}"
                        if primary else "")[:500],
        # Kept so stored failures can be re-classified after detection changes
        "excerpt": "\n".join(l[:1000] for l in lines
                             if "Exception" in l or "Error" in l or "WARN" in l)[:EXCERPT_MAX],
    }


def history_app_name(app_id: str) -> str | None:
    """Return the name the job declared for itself (SparkSession.appName).

    A job submitted by someone else carries no job-name label, so the name is read
    from the event log rather than guessed.

    Args:
        app_id: Spark application id.

    Returns:
        The declared app name, or None if the History Server has no record.
    """
    app = history(f"applications/{app_id}") or {}
    return app.get("name") or None


def stable_job_name(candidate: str | None, app_name: str) -> str | None:
    """Reject a candidate job name that changes from run to run.

    job_name groups the runs of one job. A per-run unique string would split every
    failure into its own group, which is worse than NULL: NULL is visibly missing,
    a unique string breaks aggregation silently.

    Args:
        candidate: name read from a label or the event log.
        app_name: this run's application name.

    Returns:
        The candidate if it looks stable, otherwise None.
    """
    if not candidate:
        return None
    if candidate == app_name:
        return None
    # Names carrying a date, time or hash (spark-etl-20261102-174523, run-a19a2d26af)
    if re.search(r"\d{6,}", candidate) or re.search(r"[0-9a-f]{8,}", candidate.lower()):
        return None
    return candidate


def _median(values: list) -> float:
    """Return the median of a non-empty list (the mean of the middle two if even)."""
    v = sorted(values)
    mid = len(v) // 2
    return v[mid] if len(v) % 2 else (v[mid - 1] + v[mid]) / 2


def unread_shuffle_bytes(stages: list[dict]) -> int:
    """Return the shuffle bytes that were written and not read by a stage that completed:
    the input that was waiting for the stage that failed.

    A task that dies of an OutOfMemoryError often reports nothing, so the failed stage's
    own shuffle read can be 0 although it had a gigabyte to read. What the stages before
    it wrote is on record: everything completed stages wrote, less what completed stages
    read. (Adaptive execution runs each stage as its own job, so this is taken over the
    whole application, not one job.) With more than one unfinished stage the figure is
    their input together.

    Args:
        stages: the application's stage list, every status.
    """
    done = [s for s in stages if s.get("status") == "COMPLETE"]
    written = sum(s.get("shuffleWriteBytes") or 0 for s in done)
    read = sum(s.get("shuffleReadBytes") or 0 for s in done)
    return max(0, written - read)


def task_read_spread(tasks: list[dict]) -> dict:
    """Measure how unevenly a stage's partitions read their shuffle input, in bytes.

    Wall time is no measure of it: a task attempt that was never started (rejected by an
    executor that was shutting down, lost with its executor) lasts a few milliseconds,
    and one that died of an OOM lasts as long as the heap did, so max/median of the
    durations moves from run to run on the same input. Bytes and records read do not.

    One number per partition (task index): the attempt that read the most. Attempts that
    read nothing are left out. The heaviest partition is compared with the median of the
    *other* partitions, so the measure also works when there are only two or three
    (adaptive execution coalesces small partitions).

    Args:
        tasks: the task objects of a stage's `?details=true` answer.

    Returns:
        read_tasks: partitions that read shuffle input; read_max_bytes and
        read_max_records: the heaviest partition; read_rest_bytes and read_rest_records:
        the median of the others (None when there is no other).
    """
    best: dict = {}
    for t in tasks:
        m = ((t.get("taskMetrics") or {}).get("shuffleReadMetrics")) or {}
        size = (m.get("remoteBytesRead") or 0) + (m.get("localBytesRead") or 0)
        if size > 0 and size > best.get(t.get("index"), (0, 0))[0]:
            best[t.get("index")] = (size, m.get("recordsRead") or 0)
    parts = sorted(best.values(), reverse=True)
    rest = parts[1:]
    return {
        "read_tasks": len(parts),
        "read_max_bytes": parts[0][0] if parts else None,
        "read_max_records": parts[0][1] if parts else None,
        "read_rest_bytes": _median([p[0] for p in rest]) if rest else None,
        "read_rest_records": _median([p[1] for p in rest]) if rest else None,
    }


def history_signals(app_id: str) -> dict:
    """Read failed stage shapes, executor peaks and the failed SQL plan.

    Args:
        app_id: Spark application id.

    Returns:
        failed_stages, executor_peaks, sql_ops and whether the plan has Python operators.
        Each failed stage carries its shape, its task times, the byte spread of its
        partitions (task_read_spread) and `shuffle_input` (unread_shuffle_bytes).
    """
    stages, peaks, sql_ops = [], [], []
    failed = history(f"applications/{app_id}/stages?status=FAILED") or []
    waiting = unread_shuffle_bytes(history(f"applications/{app_id}/stages") or []) if failed else 0
    for s in failed:
        # Per-task numbers are absent from the stage list, so each stage needs a detail
        # call. They are what the skew check reads.
        detail = history(f"applications/{app_id}/stages/{s.get('stageId')}/"
                         f"{s.get('attemptId')}?details=true") or {}
        raw = detail.get("tasks") or {}
        raw = list(raw.values()) if isinstance(raw, dict) else []
        tasks = sorted((t.get("duration") or 0) for t in raw)
        stages.append({
            "stage_id": s.get("stageId"),
            "attempt_id": s.get("attemptId"),
            "num_tasks": s.get("numTasks"),
            "shuffle_read": s.get("shuffleReadBytes"),
            "spill": (s.get("memoryBytesSpilled") or 0) + (s.get("diskBytesSpilled") or 0),
            "task_max_ms": tasks[-1] if tasks else None,
            "task_median_ms": tasks[len(tasks) // 2] if tasks else None,
            **task_read_spread(raw),
            "shuffle_input": waiting,
            "failure_reason": (s.get("failureReason") or "")[:500] or None,
        })
    for e in (history(f"applications/{app_id}/executors") or []):
        pm = e.get("peakMemoryMetrics") or {}
        peaks.append({
            "executor_id": e.get("id"),
            # An OOMKilled executor dies before reporting peaks, so these stay None
            "jvm_heap_peak": pm.get("JVMHeapMemory"),
            "jvm_rss_peak": pm.get("ProcessTreeJVMRSS"),
            "python_rss_peak": pm.get("ProcessTreePythonRSS"),
        })
    reads: dict = {}
    writes: dict = {}
    for x in (history(f"applications/{app_id}/sql") or []):
        if x.get("status") == "FAILED":
            sql_ops += [n.get("nodeName", "") for n in (x.get("nodes") or [])]
        # Every query, not only the failed one: what the job reads and writes (lineage).
        seen = plan.plan_tables(x.get("planDescription"))
        reads.update(dict.fromkeys(map(tuple, seen["reads"])))
        writes.update(dict.fromkeys(map(tuple, seen["writes"])))
    return {"failed_stages": stages, "executor_peaks": peaks, "sql_ops": sql_ops,
            "sql_has_python": any(any(p in op for p in PYTHON_OPS) for op in sql_ops),
            "sql_reads": [list(k) for k in reads], "sql_writes": [list(k) for k in writes]}


# ---------------------------------------------------------------- did the attempt write?

def _query_kind(execution: dict) -> str | None:
    """Say how one SQL execution writes, from its plan: None (it does not), 'staged'
    (only its last stage and the commit after it touch the target) or 'command' (it may
    change something from the moment it starts)."""
    kinds = set()
    for n in execution.get("nodes") or []:
        name = n.get("nodeName") or ""
        command = name.startswith("Execute ")
        head = (name[len("Execute "):] if command else name).split(" ")[0]
        if head in NO_WRITE_COMMANDS or head in NO_WRITE_NODES:
            continue
        if head in STAGED_WRITES and not command:
            kinds.add("staged")
        elif head == V1_FILE_WRITE:
            m = V1_ARGS_RE.search(execution.get("planDescription") or "")
            args = [a.strip() for a in m.group(1).split(",")] if m else []
            appends = ("Append" in args or "ErrorIfExists" in args) and "Overwrite" not in args
            kinds.add("staged" if appends else "command")
        elif command or WRITE_WORD_RE.match(head):
            kinds.add("command")
    return "command" if "command" in kinds else "staged" if kinds else None


def _started(stage: dict) -> bool:
    """True if a task of this stage attempt was ever launched."""
    return bool(stage.get("firstTaskLaunchedTime")) or stage.get("status") == "COMPLETE" or any(
        (stage.get(k) or 0) > 0
        for k in ("numActiveTasks", "numCompleteTasks", "numFailedTasks", "numKilledTasks"))


def _write_stage(execution: dict, jobs: dict, stages: dict) -> str:
    """Say whether the write stage of a 'staged' query that did not complete had started:
    'no', 'yes' or 'unknown' (a job or stage of it is not on record).

    The write stage is the last stage the query submits, so it has the highest stage id
    of the query's jobs. If no task of that stage was launched, nothing was written. If
    one was, the stage is the write stage unless it is known to be an earlier one: it
    wrote shuffle output, or adaptive execution submitted it (MATERIALIZE_STAGE_RE); the
    query then failed before its write stage was submitted. Any other stage that
    launched a task is taken as the write stage.
    """
    ids: list[int] = []
    for key in ("successJobIds", "failedJobIds", "runningJobIds"):
        for job_id in execution.get(key) or []:
            job = jobs.get(job_id)
            if job is None:
                return "unknown"
            ids += job.get("stageIds") or []
    if not ids:
        return "no"                      # it failed before it ran anything
    attempts = stages.get(max(ids))
    if not attempts:
        return "unknown"
    if not any(_started(s) for s in attempts):
        return "no"
    if any((s.get("shuffleWriteBytes") or 0) > 0 or (s.get("shuffleWriteRecords") or 0) > 0
           or MATERIALIZE_STAGE_RE.search(s.get("name") or "") for s in attempts):
        return "no"
    return "yes"


def write_evidence(app: dict | None, executions: list | None, jobs: list | None,
                   stages: list | None, log: str) -> dict:
    """Say from what an ended attempt left behind whether it had reached its write.

    Looked at, strongest first:
        a write that finished   a query that writes completed, or the driver log shows a
                                finished commit
        a write that started    a command ran; the write stage of a query that writes
                                launched a task; a stage ran foreach or saveAs, or
                                recorded written output; the log shows a commit started
        nothing to go by        the History Server did not answer, the event log is not
                                complete (the driver was killed), or queries, jobs or
                                stages are missing from it
        no write                otherwise: no query that writes was started, or each one
                                failed before its write stage started

    Only a write through Spark's own writers is seen. A UDF or a driver that writes
    with its own client leaves nothing here.

    Args:
        app: the History Server's `applications/<id>`, or None.
        executions: its `sql` list (every execution, with nodes and plan description),
            or None if it could not be read whole.
        jobs, stages: its `jobs` and `stages` lists (every status), or None.
        log: the driver log's text.

    Returns:
        {state: 'none' | 'started' | 'finished' | 'unknown', code: a key of WRITE_WHY,
        queries, write_queries: how many SQL executions there were and how many write}.
        Nothing a job wrote is kept: no plan text, no table, no path.
    """
    out = {"state": "unknown", "code": "no_history", "queries": None, "write_queries": None}

    def result(state: str, code: str) -> dict:
        return {**out, "state": state, "code": code}

    committed = bool(COMMITTED_RE.search(log))
    commit_started = any(rx.search(log) for rx, _ in COMMIT_START)
    if executions is None or jobs is None or stages is None or not app:
        return result("finished", "commit_logged") if committed else \
            result("started", "commit_started") if commit_started else out
    kinds = [(x, _query_kind(x)) for x in executions]
    out.update(queries=len(executions), write_queries=sum(1 for _, k in kinds if k))
    if committed or any(k and x.get("status") == "COMPLETED" for x, k in kinds):
        return result("finished", "commit_logged" if committed else "write_completed")
    if any(k == "command" for _, k in kinds):
        return result("started", "command_ran")
    if commit_started:
        return result("started", "commit_started")
    if any(SIDE_EFFECT_STAGE_RE.search(s.get("name") or "") for s in stages):
        return result("started", "side_effect_stage")
    if any((s.get("outputBytes") or 0) > 0 or (s.get("outputRecords") or 0) > 0 for s in stages):
        return result("started", "output_recorded")
    by_job = {j.get("jobId"): j for j in jobs}
    by_stage: dict = {}
    for s in stages:
        by_stage.setdefault(s.get("stageId"), []).append(s)
    reached = [_write_stage(x, by_job, by_stage) for x, k in kinds if k == "staged"]
    if "yes" in reached:
        return result("started", "write_stage_started")
    # From here on the answer would be "no write", which needs the whole record.
    if not all(a.get("completed") for a in app.get("attempts") or [{}]):
        return result("unknown", "event_log_incomplete")
    if sorted(x.get("id") for x in executions) != list(range(len(executions))):
        return result("unknown", "executions_missing")     # the oldest were dropped
    if "unknown" in reached:
        return result("unknown", "jobs_missing")
    return result("none", "write_stage_not_started" if reached else "no_write_query")


def write_signals(app_id: str, log: str, wait_s: float | None = None, *,
                  early: bool = False) -> dict:
    """Read what write_evidence() needs from the History Server.

    The History Server reads an event log some seconds after the driver closed it. An
    application it lists as not completed is asked again for up to wait_s seconds
    (REMEDIATOR_HISTORY_WAIT_S); one whose driver was killed never completes.
    """
    wait_s = config.HISTORY_WAIT_S if wait_s is None else wait_s
    base = f"applications/{app_id}"
    app, deadline = history(base), time.monotonic() + wait_s
    delay = 0.25 if early else 3.0
    while app and not all(a.get("completed") for a in app.get("attempts") or [{}]) \
            and time.monotonic() < deadline:
        time.sleep(min(delay, max(0, deadline - time.monotonic())))
        delay = min(3.0, delay * 2)
        app = history(base)
    executions: list | None = []
    for page in range(SQL_MAX_PAGES + 1):
        got = history(f"{base}/sql?details=true&planDescription=true"
                      f"&offset={page * SQL_PAGE}&length={SQL_PAGE}")
        if not isinstance(got, list) or page == SQL_MAX_PAGES:  # unreadable, or too many
            executions = None
            break
        executions += got
        if len(got) < SQL_PAGE:
            break
    jobs, stages = history(f"{base}/jobs"), history(f"{base}/stages")
    result = write_evidence(app, executions, jobs, stages, log)
    # Only a matching, completed application can certify a verified pre-write failure.
    if early and result["state"] == "none" and (
            app.get("id") != app_id or not isinstance(app["attempts"], list)
            or any(a.get("completed") is not True for a in app["attempts"])
            or not isinstance(jobs, list) or not isinstance(stages, list)):
        return write_evidence(None, None, None, None, log)
    return result

# ---------------------------------------------------------------- a job that is still running

def driver_api(driver_pod: str, path: str, port: int = 4040, namespace: str | None = None):
    """GET a path of a running driver's own REST API, or None if it does not answer.

    The driver serves the same REST API as the History Server (`/api/v1/...`) on its UI
    port for as long as it lives. It is reached through the API server's pod proxy, so
    nothing has to be forwarded and it works from wherever the API server is reached.
    The caller needs `get` on `pods/proxy` in the namespace.
    """
    try:
        return kube.client().pod_proxy(namespace or config.NAMESPACES[0], driver_pod, port,
                                       f"api/v1/{path}")
    except kube.KubeError:
        return None


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _spark_time(text: str | None) -> datetime.datetime | None:
    """Parse a time of Spark's REST API ('2026-11-20T03:11:38.123GMT'), or None."""
    try:
        return datetime.datetime.strptime(text or "", "%Y-%m-%dT%H:%M:%S.%fGMT").replace(
            tzinfo=datetime.timezone.utc)
    except ValueError:
        return None


def _since(then: datetime.datetime | None, now: datetime.datetime) -> float | None:
    return None if then is None else round(max(0.0, (now - then).total_seconds()), 1)


def commit_progress(log: str) -> dict:
    """Say whether the driver log ends inside a commit: one was started and nothing
    after it says it finished or was given up (COMMIT_START, COMMIT_END_RE).

    Returns:
        {open: bool, kind: 'table_commit' | 'file_commit' | None}. The line itself is
        not kept: it names the table.
    """
    kind, started, ended = None, -1, -1
    for i, line in enumerate(log.splitlines()):
        hit = next((k for rx, k in COMMIT_START if rx.search(line)), None)
        if hit:
            kind, started = hit, i
        elif COMMIT_END_RE.search(line):
            ended = i
    return {"open": started > ended, "kind": kind if started > ended else None}


def stage_progress(stage: dict, tasks: list[dict], now: datetime.datetime) -> dict:
    """Describe one active stage: how far it is, and how long since it last moved.

    Args:
        stage: its entry in the REST API's stage list.
        tasks: the task objects of its `?details=true` answer; may be empty.
        now: the time of the observation.

    Returns:
        num_tasks, tasks_active, tasks_complete, tasks_failed; running_s since the stage
        was submitted; idle_s since one of its tasks last finished (since it was
        submitted, if none has); longest_task_s, the longest a task still running has
        run; median_done_s, the median run time of its finished tasks.
    """
    done = [t for t in tasks if t.get("status") == "SUCCESS"]
    finished = [start + datetime.timedelta(milliseconds=t.get("duration") or 0)
                for t in done if (start := _spark_time(t.get("launchTime")))]
    last = max(finished, default=None)
    running = [r for r in (_since(_spark_time(t.get("launchTime")), now)
                           for t in tasks if t.get("status") == "RUNNING") if r is not None]
    submitted = _spark_time(stage.get("submissionTime"))
    return {
        "stage_id": stage.get("stageId"),
        "attempt_id": stage.get("attemptId"),
        "num_tasks": stage.get("numTasks"),
        "tasks_active": stage.get("numActiveTasks"),
        "tasks_complete": stage.get("numCompleteTasks"),
        "tasks_failed": stage.get("numFailedTasks"),
        "running_s": _since(submitted, now),
        "idle_s": _since(last or submitted, now),
        "longest_task_s": max(running, default=None),
        "median_done_s": (round(statistics.median((t.get("duration") or 0) for t in done) / 1000, 1)
                          if done else None),
    }


def live_signals(cr: dict, pods: list[dict], log: str,
                 now: datetime.datetime | None = None) -> dict:
    """Read what a job that is still running is doing, for a job the scheduler gave up
    waiting for.

    Three questions, each from where it can be answered while the job lives:

        does it have executors?   the pods (Pending, unschedulable, waiting for an
                                  image) and the driver's executor list
        is a stage moving?        the driver's REST API: the active stages, their task
                                  counts and when a task of each last finished. If the
                                  driver does not answer, the History Server is asked
                                  (it knows a running application only when its event
                                  log is readable in progress)
        is it committing?         the driver log (commit_progress), and whether a query
                                  that writes is running

    Args:
        cr: the SparkApplication.
        pods: pod_signal() of its pods.
        log: the driver log's text.
        now: the time of the observation; the current time when left out.

    Returns:
        state, observed_at, elapsed_s; executors {requested, pods, running, pending,
        unschedulable, image_wait, registered}; ui ('driver', 'history' or None);
        active_stages (stage_progress, at most LIVE_STAGES), stages_complete, idle_s
        (since anything last finished: the smallest of the active stages', or since the
        last stage completed), write_running, commit.
    """
    now = now or _now()
    status, spec = cr.get("status", {}), cr.get("spec", {})
    app_id = status.get("sparkApplicationId", "")
    driver = next((p for p in pods if p["role"] == "driver"), None)
    executors = [p for p in pods if p["role"] == "executor"]
    pending = [e for e in executors if e.get("phase") == "Pending"]
    conf = spec.get("sparkConf", {}) or {}
    started = None
    try:
        started = datetime.datetime.strptime(
            status.get("lastSubmissionAttemptTime") or "", "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=datetime.timezone.utc)
    except ValueError:
        pass
    out = {
        "state": (status.get("applicationState") or {}).get("state") or "",
        "observed_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "elapsed_s": _since(started, now),
        "executors": {
            "requested": (spec.get("executor") or {}).get("instances"),
            "dynamic": str(conf.get("spark.dynamicAllocation.enabled", "")).lower() == "true",
            "pods": len(executors),
            "running": sum(1 for e in executors if e.get("phase") == "Running"),
            "pending": len(pending),
            "unschedulable": sum(1 for e in pending if e.get("unschedulable")),
            "image_wait": sum(1 for e in pending if e.get("waiting_reason")),
            "registered": None,
        },
        "ui": None, "active_stages": [], "stages_complete": None, "idle_s": None,
        "write_running": False, "commit": commit_progress(log),
    }
    if not app_id or not driver or driver.get("phase") != "Running":
        return out                      # no driver to ask, and nothing has run

    try:
        port = int(conf.get("spark.ui.port") or 4040)
    except ValueError:
        port = 4040
    base = f"applications/{app_id}"
    namespace = (cr.get("metadata") or {}).get("namespace")
    stages = driver_api(driver["pod_name"], f"{base}/stages", port, namespace)
    if stages is not None:
        out["ui"] = "driver"
        ask = lambda path: driver_api(driver["pod_name"], path, port, namespace)  # noqa: E731
    else:
        stages, ask = history(f"{base}/stages"), history
        if stages is None:
            return out
        out["ui"] = "history"

    active = [s for s in stages if s.get("status") == "ACTIVE"]
    for s in active[:LIVE_STAGES]:
        detail = ask(f"{base}/stages/{s.get('stageId')}/{s.get('attemptId')}?details=true") or {}
        raw = detail.get("tasks") or {}
        out["active_stages"].append(
            stage_progress(s, list(raw.values()) if isinstance(raw, dict) else [], now))
    done = [s for s in stages if s.get("status") == "COMPLETE"]
    out["stages_complete"] = len(done)
    idle = [s["idle_s"] for s in out["active_stages"] if s["idle_s"] is not None]
    last_stage = max((t for t in (_spark_time(s.get("completionTime")) for s in done) if t),
                     default=None)
    out["idle_s"] = min(idle) if idle else _since(last_stage, now)
    registered = ask(f"{base}/executors")
    if registered is not None:
        out["executors"]["registered"] = sum(1 for e in registered if e.get("id") != "driver")
    for x in (ask(f"{base}/sql") or []):
        if x.get("status") == "RUNNING" and any(
                any(w in (n.get("nodeName") or "") for w in WRITE_OPS)
                for n in (x.get("nodes") or [])):
            out["write_running"] = True
    return out


def _state(cr: dict) -> str:
    return ((cr.get("status") or {}).get("applicationState") or {}).get("state") or ""


def _gone(check, timeout_s: float) -> bool:
    """Ask `check` every STOP_POLL_S until it says True or timeout_s has passed."""
    deadline = time.monotonic() + timeout_s
    while not check():
        if time.monotonic() >= deadline:
            return False
        time.sleep(STOP_POLL_S)
    return True


def stop(app_name: str) -> bool:
    """Delete a SparkApplication that has not ended, and wait until its pods are gone.

    Called once the job's evidence is stored: a deleted SparkApplication takes its
    pods, its driver log and its live REST API with it. A job that has ended
    (ENDED_STATES) is left as it is; it holds no resources and is kept for its evidence.

    Returns:
        True if the job was still running and is now deleted; False if there was nothing
        to stop (it has ended, or it does not exist).

    Raises:
        RuntimeError: if it could not be read or deleted, or its pods are still there
            after STOP_TIMEOUT_S. The job may still be running.
    """
    k = kube.client()
    try:
        found = locate(app_name, strict=True)
        if not found or _state(found[1]) in ENDED_STATES:
            return False
        ns, cr = found
        name, uid = cr["metadata"]["name"], cr["metadata"].get("uid")
        k.delete_app(ns, name, uid)

        def deleted() -> bool:
            now = k.get_app(ns, name)
            return now is None or now["metadata"].get("uid") != uid
        if not _gone(deleted, STOP_TIMEOUT_S):
            raise kube.KubeError(f"it is still there after {STOP_TIMEOUT_S}s")
    except kube.KubeError as exc:
        raise RuntimeError(f"could not delete SparkApplication '{app_name}': "
                           f"{str(exc)[:300]}") from exc
    # The pods go by garbage collection after their owner; a re-run must not start
    # while the old driver can still write.
    try:
        left: list = []

        def no_pods() -> bool:
            left[:] = [p["metadata"]["name"] for p in k.list_pods(ns, f"{APP_LABEL}={name}")]
            return not left
        if not _gone(no_pods, STOP_TIMEOUT_S):
            raise kube.KubeError(f"{', '.join(left[:5])} after {STOP_TIMEOUT_S}s")
    except kube.KubeError as exc:
        raise RuntimeError(f"SparkApplication '{app_name}' is deleted but its pods are not "
                           f"gone: {str(exc)[:300]}") from exc
    return True


def find(prefix: str, labels: dict | None = None, strict: bool = False) -> str | None:
    """Return the most recent SparkApplication submitted for one attempt.

    It is selected by the attempt's labels (run_labels). A SparkApplication submitted
    without them (before they existed, or by a submitter that does not set them) is
    found by the attempt's name prefix among those that carry no RUN_LABEL, unless
    REMEDIATOR_KUBE_NAME_FALLBACK is turned off.

    Args:
        prefix: the attempt's name prefix (SparkJobType.unit_name).
        labels: the attempt's labels; without them only the prefix is used.
        strict: raise SourceUnavailable when a namespace could not be listed, instead
            of answering None as if nothing had been submitted.
    """
    k, cands = kube.client(), []
    if labels:
        pick = kube.selector({key: labels[key] for key in (RUN_LABEL, ATTEMPT_LABEL)})
        for ns in config.NAMESPACES:
            cands += [(ns, i) for i in _read(f"SparkApplications in {ns}",
                                             lambda ns=ns: k.list_apps(ns, pick), [],
                                             strict)]
    if not cands and config.KUBE_NAME_FALLBACK == "on":
        for ns in config.NAMESPACES:
            cands += [(ns, i) for i in _read(f"SparkApplications in {ns}",
                                             lambda ns=ns: k.list_apps(ns, f"!{RUN_LABEL}"), [],
                                             strict)
                      if i["metadata"]["name"].startswith(prefix)]
    if not cands:
        return None
    ns, newest = max(cands, key=lambda c: c[1]["metadata"].get("creationTimestamp", ""))
    return unit_name(ns, newest["metadata"]["name"])


def failed_units() -> list[str]:
    """Return the names of every SparkApplication currently in state FAILED."""
    k = kube.client()
    return [unit_name(ns, i["metadata"]["name"])
            for ns in config.NAMESPACES
            for i in _read(f"SparkApplications in {ns}", lambda ns=ns: k.list_apps(ns), [])
            if _state(i) == "FAILED"]


# ---------------------------------------------------------------- what is left behind

def units() -> list[dict]:
    """Describe every SparkApplication in the configured namespaces, for cleanup.

    Returns:
        One dict per SparkApplication: name (the unit name), cluster, namespace, uid,
        state, ended (True in a FINAL_STATES state) and ended_at (when it ended, else
        when it was created; ISO text or None).

    Raises:
        kube.KubeError: if a namespace could not be listed. Nothing is concluded from
            half a list.
    """
    out = []
    for ns in config.NAMESPACES:
        for i in kube.client().list_apps(ns):
            meta, status = i["metadata"], i.get("status") or {}
            out.append({
                "name": unit_name(ns, meta["name"]),
                "cluster": config.KUBE_CLUSTER, "namespace": ns,
                "uid": meta.get("uid"), "state": _state(i),
                "ended": _state(i) in FINAL_STATES,
                "ended_at": status.get("terminationTime") or meta.get("creationTimestamp"),
            })
    return out


def delete_unit(unit: dict, dry_run: bool = False) -> dict:
    """Delete one SparkApplication that has ended, and its driver and executor pods.

    The object is read again first: it is deleted only if it is still the one units()
    described (same uid), is in a final state, and none of its pods is running or
    waiting to run. The pods are deleted by name as well, so that none stays when
    garbage collection does not reach it.

    Args:
        unit: an entry of units().
        dry_run: change nothing; say what would be deleted.

    Returns:
        {deleted: bool, pods: the pod names, why: the reason when it was left alone}.

    Raises:
        kube.KubeError: if the cluster could not be asked, or refused a delete.
    """
    k = kube.client()
    ns, name = unit["namespace"], split_name(unit["name"])[1]
    cr = k.get_app(ns, name)
    if cr is None:
        return {"deleted": False, "pods": [], "why": "it is gone already"}
    if cr["metadata"].get("uid") != unit["uid"]:
        return {"deleted": False, "pods": [], "why": "another object has its name now"}
    if _state(cr) not in FINAL_STATES:
        return {"deleted": False, "pods": [], "why": f"its state is now '{_state(cr)}'"}
    pods = k.list_pods(ns, f"{APP_LABEL}={name}")
    alive = [p["metadata"]["name"] for p in pods
             if (p.get("status") or {}).get("phase") in ("Running", "Pending")]
    names = [p["metadata"]["name"] for p in pods]
    if alive:
        return {"deleted": False, "pods": names,
                "why": f"pod {alive[0]} is still running or waiting"}
    if not dry_run:
        k.delete_app(ns, name, unit["uid"])
        for p in pods:
            k.delete_pod(ns, p["metadata"]["name"], p["metadata"].get("uid"))
    return {"deleted": True, "pods": names, "why": None}


def _elapsed(start: str | None, end: str | None) -> float | None:
    """Return elapsed seconds between two CR timestamps, or None if either is missing."""
    if not start or not end:
        return None
    import datetime as _dt
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    try:
        a = _dt.datetime.strptime(start, fmt)
        b = _dt.datetime.strptime(end, fmt)
    except ValueError:
        return None
    return round((b - a).total_seconds(), 1)


def config_of(spec: dict) -> dict:
    """Return the settings a SparkApplication spec ran with, as the classifier reads
    them (classifier.current_value): sizes, spark conf and the driver's env."""
    driver, executor = spec.get("driver") or {}, spec.get("executor") or {}
    return {
        # Python or R changes Spark's default memoryOverhead factor on Kubernetes
        "app_type": spec.get("type"),
        "driver_memory": driver.get("memory"),
        "driver_cores": driver.get("cores"),
        "driver_overhead": driver.get("memoryOverhead"),
        "executor_memory": executor.get("memory"),
        "executor_cores": executor.get("cores"),
        "executor_instances": executor.get("instances"),
        "executor_overhead": executor.get("memoryOverhead"),
        "conf": spec.get("sparkConf", {}) or {},
        "env": {e["name"]: e.get("value") for e in (driver.get("env") or [])
                if e.get("value") is not None},
    }


def collect(app_name: str, signal: str | None = None, strict: bool = False) -> dict:
    """Collect every signal for one failed SparkApplication.

    Args:
        app_name: SparkApplication name.
        signal: why the scheduler ended the attempt, if it was not the job failing:
            'timeout' when its deadline passed. A job that is then still running is
            read while it lives (live_signals) and recorded as a failed attempt: state
            'FAILED', ended now, with the state it was really in under `live`.
        strict: raise SourceUnavailable when the SparkApplication, its pods or the
            driver log could not be asked for, instead of collecting without them.

    Returns:
        Identity, state, config snapshot, executor and driver pod signals, log signals
        and History Server signals; `writes` (write_evidence) for a job that has ended;
        `signal` and `live` for an attempt the scheduler ended.

    Raises:
        JobNotFound: if the SparkApplication does not exist.
        SourceUnavailable: with `strict`, if the cluster could not be asked.
    """
    found = locate(app_name, strict="source" if strict else False)
    if not found:
        raise JobNotFound(f"SparkApplication '{app_name}' not found")
    namespace, cr = found
    app_name = split_name(app_name)[1]
    cr["metadata"].setdefault("namespace", namespace)

    status = cr.get("status", {})
    spec = cr.get("spec", {})
    app_id = status.get("sparkApplicationId", "")
    driver_pod = status.get("driverInfo", {}).get("podName") or f"{app_name}-driver"

    # Selected by the operator's own label, not our run-id convention, so this works
    # whoever submitted the job.
    pods = [pod_signal(p) for p in _read(
        f"pods of {namespace}/{app_name}",
        lambda: kube.client().list_pods(namespace, f"{APP_LABEL}={app_name}"), [], strict)]
    executors = [p for p in pods if p["role"] == "executor"]

    hist = history_signals(app_id) if app_id else {
        "failed_stages": [], "executor_peaks": [], "sql_ops": [], "sql_has_python": False,
        "sql_reads": [], "sql_writes": []}
    # Merge peaks into the executor list; History Server and pod ids match
    peaks = {p["executor_id"]: p for p in hist["executor_peaks"]}
    for e in executors:
        e.update({k: v for k, v in (peaks.get(e["executor_id"]) or {}).items()
                  if k != "executor_id"})

    # Our own label first, then the name the job declared. NULL if neither is usable.
    labels = cr["metadata"].get("labels", {})
    job_name = labels.get("job-name") or stable_job_name(
        history_app_name(app_id) if app_id else None, app_name)
    log_text = driver_log(driver_pod, namespace, strict)
    state = status.get("applicationState", {}).get("state")
    ended_at = status.get("terminationTime")
    live = None
    if signal and state not in ENDED_STATES:
        live = live_signals(cr, pods, log_text)
        state, ended_at = "FAILED", ended_at or live["observed_at"]
    # What the attempt wrote is read once it has ended without completing; a job that
    # still runs can start its write after it was looked at.
    writes = (write_signals(app_id, log_text)
              if app_id and live is None and state in ENDED_STATES and state != "COMPLETED"
              else None)
    ev = {
        "app_name": app_name,
        # The name is unique only inside one namespace and can be reused; the uid cannot.
        "unit": {"cluster": config.KUBE_CLUSTER, "namespace": namespace,
                 "uid": cr["metadata"].get("uid")},
        "job_name": job_name,
        # run_id equals the app name by convention; for external jobs it is the only id.
        "run_id": labels.get("run-id") or app_name,
        "spark_app_id": app_id,
        "state": state,
        "error_message": status.get("applicationState", {}).get("errorMessage"),
        "failed_at": ended_at,
        "started_at": status.get("lastSubmissionAttemptTime"),
        "duration_s": _elapsed(status.get("lastSubmissionAttemptTime"), ended_at),
        "config": config_of(spec),
        "executors": executors,
        "driver": next((p for p in pods if p["role"] == "driver"), None),
        "oom_killed": [e for e in executors if e["reason"] == "OOMKilled" or e["exit_code"] == 137],
        "jvm_oom_exit": [e for e in executors if e["exit_code"] == 52],
        "log": parse_log(log_text),
        "history": hist,
    }
    if writes:
        ev["writes"] = writes
    if signal:
        ev["signal"] = signal
    if live:
        ev["live"] = live
    return ev
