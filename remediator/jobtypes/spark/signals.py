"""Evidence as facts under keys from a fixed vocabulary.

    extract(ev) -> [(key, kind, value, source)]

A key is `<name>=<value>` or a bare flag, e.g. `exit_code=137`,
`exception=CommitFailedException`, `pod.waiting_reason=ImagePullBackOff`, `log.jvm_oom`.
The sorted set of keys is a failure's signature.

Every key and value is either a number, or a string written in this file or in the
classifier's own tables. Nothing a job wrote is copied: no message, no path, no table,
pod or class name the job chose. That is what lets these keys be sent to a model
(docs/ontology.md, 6.1). An exception class is a signal only if patterns.SIGNATURES
names it; a Spark error condition only if it has the shape of one.
"""
from __future__ import annotations

import re

from remediator import config
from remediator.jobtypes.spark import classifier, patterns

# Container termination reasons Kubernetes itself sets.
POD_REASONS = ("OOMKilled", "Error", "Completed", "ContainerCannotRun", "DeadlineExceeded",
               "StartError", "Evicted")
WAITING_REASONS = classifier.IMAGE_REASONS + (
    "CrashLoopBackOff", "CreateContainerConfigError", "CreateContainerError",
    "ContainerCreating", "PodInitializing")
# Boolean findings of collector.parse_log(); each is a phrase the collector looked for.
LOG_FLAGS = ("python_memory_error", "jvm_oom", "offheap_alloc", "gc_overhead",
             "broadcast_build", "max_result_size", "no_space", "s3_pool", "kryo_buffer",
             "fetch_failed", "heartbeat_timeout", "broadcast_timeout", "exit137", "exit52")
# Physical plan operators the classifier reads. Other operator names are left out: a
# scan or a write command can carry a table or a path in its name.
PLAN_OPS = ("Exchange", "HashAggregate", "SortAggregate", "ObjectHashAggregate", "Sort",
            "SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BroadcastExchange",
            "BroadcastNestedLoopJoin", "Window", "MapInPandas", "ArrowEvalPython",
            "BatchEvalPython", "FlatMapGroupsInPandas", "PythonUDTF")
# What a task log says about the task itself (airflow_log.task_signals).
TASK_EXIT_CODES = (0, 1, 2, 3, 4)

# Exception names from the signature table: a needle that is a class name, not a phrase.
_CLASS = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
EXCEPTIONS = tuple(dict.fromkeys(
    n for _code, _mode, kind, needles in patterns.SIGNATURES if kind in ("exc", "py")
    for n in needles if _CLASS.match(n) and n.split(".")[-1][:1].isupper()))
# Spark error conditions are upper-case constants, optionally with a sub-condition.
_CONDITION = re.compile(r"^[A-Z][A-Z0-9_]{2,60}(\.[A-Z][A-Z0-9_]{2,60})?$")


def extract(ev: dict) -> list[tuple[str, str, str | None, str]]:
    """Return the fixed-vocabulary facts of one collected failure.

    Args:
        ev: collector.collect() output.

    Returns:
        (key, kind, value, source) rows, unique by key, sorted by key.
    """
    out: dict[str, tuple[str, str, str | None, str]] = {}

    def add(key: str, kind: str, value=None, source: str = "pod") -> None:
        out[key] = (key, kind, None if value is None else str(value), source)

    pods = [p for p in [ev.get("driver"), *(ev.get("executors") or [])] if p]
    for p in pods:
        role = "driver" if p.get("role") == "driver" else "executor"
        code = p.get("exit_code")
        if isinstance(code, int) and not isinstance(code, bool):
            add(f"exit_code={code}", "exit_code", code)
            add(f"{role}.exit_code={code}", "exit_code", code)
        if p.get("reason") in POD_REASONS:
            add(f"pod.reason={p['reason']}", "pod_status", p["reason"])
        if p.get("waiting_reason") in WAITING_REASONS:
            add(f"pod.waiting_reason={p['waiting_reason']}", "pod_status", p["waiting_reason"])
        if p.get("pod_reason") == "Evicted":
            add("pod.reason=Evicted", "pod_status", "Evicted")
        if p.get("disruption") in classifier.DISRUPTIONS:
            add(f"pod.disruption={p['disruption']}", "pod_status", p["disruption"])
        if p.get("unschedulable"):
            add(f"pod.unschedulable={role}", "pod_status", role)
    if ev.get("oom_killed"):
        add("pod.oom_killed", "pod_status")

    log = ev.get("log") or {}
    for flag in LOG_FLAGS:
        if log.get(flag) is True:
            add(f"log.{flag}", "log_flag", source="log")
    texts = [f"{e.get('class') or ''}: {e.get('message') or ''}"
             for e in (log.get("exceptions") or [])]
    py_class = ((log.get("python_exc") or {}).get("class") or "").split(".")[-1]
    for name in EXCEPTIONS:
        if any(name in t for t in texts) or (py_class and py_class.endswith(name)):
            short = name.split(".")[-1]
            add(f"exception={short}", "exception", short, "log")
    for cond in log.get("error_classes") or []:
        if isinstance(cond, str) and _CONDITION.match(cond):
            add(f"error_condition={cond}", "error_condition", cond, "log")

    task = ev.get("task") or {}
    if task.get("not_started"):
        add("task.not_started", "task_state", source="task_log")
    for sub in task.get("submits") or []:
        if sub.get("rc") in TASK_EXIT_CODES:
            add(f"submit.exit_code={sub['rc']}", "exit_code", sub["rc"], "task_log")
    if classifier.CANDIDATE_CAP_RE.search(task.get("message") or ""):
        add("task.guard=candidate_cap", "task_state", "candidate_cap", "task_log")

    # An attempt the scheduler ended, and what the job was doing then (collector.live_signals)
    if ev.get("signal") == "timeout":
        add("task.timeout", "task_state", source="scheduler")
    live = ev.get("live")
    if live:
        ex = live.get("executors") or {}
        if not ex.get("running"):
            add("live.executors=none", "live_state", "none")
        if ex.get("pending"):
            add("live.executors_pending", "live_state")
        if (live.get("commit") or {}).get("open"):
            add("live.commit_open", "live_state", source="log")
        if live.get("write_running"):
            add("live.write_running", "live_state", source="live")
        if any(s.get("tasks_active") for s in live.get("active_stages") or []):
            add("live.stage_active", "live_state", source="live")
        if live.get("idle_s") is not None and live["idle_s"] >= config.HANG_IDLE_S:
            add("live.idle", "live_state", source="live")
        if live.get("ui") is None:
            add("live.no_ui", "live_state", source="live")

    hist = ev.get("history") or {}
    for op in hist.get("sql_ops") or []:
        if op in PLAN_OPS:
            add(f"plan_op={op}", "plan_op", op, "history")
    if hist.get("sql_has_python"):
        add("plan.python", "plan_op", source="history")
    for st in hist.get("failed_stages") or []:
        if st.get("num_tasks") == 1:
            add("stage.single_task", "stage_shape", source="history")
        if st.get("spill"):
            add("stage.spill", "stage_shape", source="history")
        if st.get("shuffle_read"):
            add("stage.shuffle_read", "stage_shape", source="history")
        mx, med = st.get("task_max_ms"), st.get("task_median_ms")
        if mx and med and mx / med >= classifier.SKEW_RATIO:
            add("stage.skew", "stage_shape", source="history")
    return [out[k] for k in sorted(out)]


def _bucket(ratio: float | None, edges: tuple[tuple[float, str], ...], top: str) -> str:
    """Name the range a ratio falls in; 'unknown' without one."""
    if ratio is None:
        return "unknown"
    for limit, name in edges:
        if ratio < limit:
            return name
    return top


def coarse(ev: dict) -> dict:
    """Return the numbers behind a classification as ranges, never as values.

    These go to a model next to the signal keys, so each is a category name written
    here: how much of the heap one task has the spill and the shuffle partitions took,
    how uneven the failed stage's tasks were, how many executors died.

    Returns:
        {executors_failed, failed_stage_tasks, spill_to_task_heap,
         shuffle_partition_to_task_heap, slowest_task_to_median, heap_peak_to_limit}
    """
    cfg = ev.get("config") or {}
    heap = classifier._task_heap_mb(cfg) * 2**20
    stages = (ev.get("history") or {}).get("failed_stages") or []
    executors = ev.get("executors") or []
    died = [e for e in executors if e.get("exit_code") not in (0, None)]
    spill = max(((s.get("spill") or 0) for s in stages), default=0)
    each = max(((s.get("shuffle_input") or 0) / s["num_tasks"]
                for s in stages if s.get("num_tasks")), default=0)
    spread = max((s["task_max_ms"] / s["task_median_ms"] for s in stages
                  if s.get("task_max_ms") and s.get("task_median_ms")), default=None)
    tasks = min((s["num_tasks"] for s in stages if s.get("num_tasks")), default=None)
    peak = max(((e.get("jvm_heap_peak") or 0) for e in executors), default=0)
    limit = classifier._mib(cfg.get("executor_memory")) * 2**20
    return {
        "executors_failed": ("unknown" if not executors else "none" if not died else
                             "all" if len(died) == len(executors) else "some"),
        "failed_stage_tasks": _bucket(tasks, ((2, "one"), (9, "2_to_8")), "more_than_8"),
        "spill_to_task_heap": ("none" if not spill else _bucket(
            spill / heap, ((0.5, "under_half"), (2, "half_to_2x")), "over_2x")),
        "shuffle_partition_to_task_heap": ("unknown" if not each else _bucket(
            each / heap, ((0.25, "under_quarter"), (1, "quarter_to_1x")), "over_1x")),
        "slowest_task_to_median": _bucket(spread, ((2, "under_2x"), (5, "2x_to_5x")), "over_5x"),
        "heap_peak_to_limit": ("unknown" if not peak or not limit else _bucket(
            peak / limit, ((0.5, "under_half"), (0.9, "half_to_90pct")), "over_90pct")),
    }
