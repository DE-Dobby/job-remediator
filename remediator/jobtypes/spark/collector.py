"""Collect failure signals for a SparkApplication from outside the job.

Four sources:
    SparkApplication CR   final state, errorMessage, config snapshot
    executor/driver pods  terminated.reason / exitCode (137 vs 52)
    driver log            exceptions and their messages
    History Server REST   failed stage shape, executor peaks, failed SQL plan

CLI: python -m remediator.cli collect <app-name>
"""
from __future__ import annotations

import json
import re
import subprocess
import urllib.error
import urllib.request

from remediator import config
from remediator.errors import JobNotFound

NAMESPACE = config.NAMESPACE
LOG_TAIL = 4000          # max driver log lines to read
EXCERPT_MAX = 40000      # max stored log excerpt length

# Spark error classes are logged as [DIVIDE_BY_ZERO]. Matched by pattern, not a list.
ERROR_CLASS_RE = re.compile(r"\[([A-Z][A-Z0-9_.]{3,})\]")
JSON_CLASS_RE = re.compile(r'"errorClass":\s*"([^"]+)"')
# Every JVM failure is logged in this form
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


def kubectl(*args: str) -> str:
    """Run kubectl against the configured context and return stdout."""
    ctx = ["--context", config.KUBE_CONTEXT] if config.KUBE_CONTEXT else []
    r = subprocess.run(["kubectl", *ctx, *args], capture_output=True, text=True)
    return r.stdout


def kubectl_json(*args: str) -> dict:
    """Run kubectl with -o json and return the parsed object, or {} if empty."""
    out = kubectl(*args, "-o", "json")
    return json.loads(out) if out.strip() else {}


def history(path: str):
    """GET a Spark History Server REST path, or None if it is unreachable."""
    try:
        with urllib.request.urlopen(f"{config.HISTORY_URL}/{path}", timeout=10) as r:
            return json.load(r)
    except (urllib.error.URLError, json.JSONDecodeError, TimeoutError):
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


def log_signals(driver_pod: str) -> dict:
    """Read a driver pod's log and extract its error content. See parse_log()."""
    return parse_log(kubectl("-n", NAMESPACE, "logs", driver_pod, f"--tail={LOG_TAIL}"))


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
        # What the driver process died with ({} if the log does not show it)
        "failing_exception": failing,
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
        "no_space": in_msg("No space left on device"),
        "s3_pool": in_msg("Timeout waiting for connection from pool"),
        "kryo_buffer": in_msg("Kryo serialization failed"),
        "fetch_failed": in_class("FetchFailed") or in_msg("FetchFailed"),
        "heartbeat_timeout": in_msg("heartbeat timed out"),
        "broadcast_timeout": bool(re.search(r"Could not execute broadcast in \d+ secs", log)),
        # Kernel and JVM exits leave no exception; only the driver's notice line.
        "exit137": "exit code 137" in log,
        "exit52": "exit code 52" in log,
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
    for x in (history(f"applications/{app_id}/sql") or []):
        if x.get("status") == "FAILED":
            sql_ops += [n.get("nodeName", "") for n in (x.get("nodes") or [])]
    return {"failed_stages": stages, "executor_peaks": peaks, "sql_ops": sql_ops,
            "sql_has_python": any(any(p in op for p in PYTHON_OPS) for op in sql_ops)}


def find(prefix: str) -> str | None:
    """Return the most recent SparkApplication whose name starts with the attempt's prefix."""
    data = kubectl_json("-n", NAMESPACE, "get", "sparkapplications")
    cands = [i for i in data.get("items", []) if i["metadata"]["name"].startswith(prefix)]
    if not cands:
        return None
    cands.sort(key=lambda i: i["metadata"].get("creationTimestamp", ""))
    return cands[-1]["metadata"]["name"]


def failed_units() -> list[str]:
    """Return the names of every SparkApplication currently in state FAILED."""
    data = kubectl_json("-n", NAMESPACE, "get", "sparkapplications")
    return [i["metadata"]["name"] for i in data.get("items", [])
            if (i.get("status", {}).get("applicationState", {}) or {}).get("state") == "FAILED"]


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


def collect(app_name: str) -> dict:
    """Collect every signal for one failed SparkApplication.

    Args:
        app_name: SparkApplication name.

    Returns:
        Identity, state, config snapshot, executor and driver pod signals, log signals
        and History Server signals.

    Raises:
        JobNotFound: if the SparkApplication does not exist.
    """
    cr = kubectl_json("-n", NAMESPACE, "get", "sparkapplication", app_name)
    if not cr:
        raise JobNotFound(f"SparkApplication '{app_name}' not found")

    status = cr.get("status", {})
    spec = cr.get("spec", {})
    conf = spec.get("sparkConf", {}) or {}
    app_id = status.get("sparkApplicationId", "")
    driver_pod = status.get("driverInfo", {}).get("podName") or f"{app_name}-driver"
    env = {e["name"]: e.get("value") for e in ((spec.get("driver") or {}).get("env") or [])
           if e.get("value") is not None}

    # Selected by the operator's own label, not our run-id convention, so this works
    # whoever submitted the job.
    pods = [pod_signal(p) for p in kubectl_json(
        "-n", NAMESPACE, "get", "pods",
        "-l", f"sparkoperator.k8s.io/app-name={app_name}").get("items", [])]
    executors = [p for p in pods if p["role"] == "executor"]

    hist = history_signals(app_id) if app_id else {
        "failed_stages": [], "executor_peaks": [], "sql_ops": [], "sql_has_python": False}
    # Merge peaks into the executor list; History Server and pod ids match
    peaks = {p["executor_id"]: p for p in hist["executor_peaks"]}
    for e in executors:
        e.update({k: v for k, v in (peaks.get(e["executor_id"]) or {}).items()
                  if k != "executor_id"})

    # Our own label first, then the name the job declared. NULL if neither is usable.
    labels = cr["metadata"].get("labels", {})
    job_name = labels.get("job-name") or stable_job_name(
        history_app_name(app_id) if app_id else None, app_name)
    return {
        "app_name": app_name,
        # The name is unique only inside one namespace and can be reused; the uid cannot.
        "unit": {"cluster": config.KUBE_CONTEXT or "default", "namespace": NAMESPACE,
                 "uid": cr["metadata"].get("uid")},
        "job_name": job_name,
        # run_id equals the app name by convention; for external jobs it is the only id.
        "run_id": labels.get("run-id") or app_name,
        "spark_app_id": app_id,
        "state": status.get("applicationState", {}).get("state"),
        "error_message": status.get("applicationState", {}).get("errorMessage"),
        "failed_at": status.get("terminationTime"),
        "started_at": status.get("lastSubmissionAttemptTime"),
        "duration_s": _elapsed(status.get("lastSubmissionAttemptTime"),
                               status.get("terminationTime")),
        "config": {
            # Python or R changes Spark's default memoryOverhead factor on Kubernetes
            "app_type": spec.get("type"),
            "driver_memory": (spec.get("driver") or {}).get("memory"),
            "driver_cores": (spec.get("driver") or {}).get("cores"),
            "driver_overhead": (spec.get("driver") or {}).get("memoryOverhead"),
            "executor_memory": (spec.get("executor") or {}).get("memory"),
            "executor_cores": (spec.get("executor") or {}).get("cores"),
            "executor_instances": (spec.get("executor") or {}).get("instances"),
            "executor_overhead": (spec.get("executor") or {}).get("memoryOverhead"),
            "conf": conf,
            "env": env,
        },
        "executors": executors,
        "driver": next((p for p in pods if p["role"] == "driver"), None),
        "oom_killed": [e for e in executors if e["reason"] == "OOMKilled" or e["exit_code"] == 137],
        "jvm_oom_exit": [e for e in executors if e["exit_code"] == 52],
        "log": log_signals(driver_pod),
        "history": hist,
    }
