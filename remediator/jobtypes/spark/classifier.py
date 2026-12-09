"""Turn the signals collected for a failed SparkApplication into an error_code and a
failure_mode.

error_code is the unit a rule acts on, failure_mode is for aggregation.
Classification lives in code; remediation rules live in Postgres (see rules.py).

Two kinds of branch. The memory and shuffle branches weigh several signals against each
other (exit codes, stage shape, the plan) and were checked against reproduction jobs.
The branches after them go by a name alone: a pod status field, or an exception class or
error condition listed in patterns.py. Those were not reproduced on a cluster.
"""
from __future__ import annotations

from remediator.jobtypes.spark import patterns

SKEW_RATIO = 5          # heaviest partition / median of the others, at or above: skew
# Container waiting reasons that mean the image cannot be had (Kubernetes "Images" doc)
IMAGE_REASONS = ("ImagePullBackOff", "ErrImagePull", "InvalidImageName", "ErrImageNeverPull")
# DisruptionTarget condition reasons (Kubernetes "Pod disruption conditions")
DISRUPTIONS = ("PreemptionByScheduler", "TerminationByKubelet", "EvictionByEvictionAPI",
               "DeletionByTaintManager")


def _evicted(pod: dict) -> bool:
    """Return True if the pod was taken away by the cluster, not ended by the job."""
    return pod.get("pod_reason") == "Evicted" or pod.get("disruption") in DISRUPTIONS


def _never_started(ev: dict, test) -> tuple[str, dict] | None:
    """Return ('driver' | 'executor', pod) if the job could not start for `test`'s reason.

    The driver counts on its own. Executors count only when it holds for every one of
    them: a job that ran on three executors while a fourth stayed Pending did not fail
    because of the fourth.
    """
    driver = ev.get("driver") or {}
    if test(driver):
        return "driver", driver
    executors = ev["executors"]
    if executors and all(test(e) for e in executors):
        return "executor", executors[0]
    return None


def _plan_has(ops: list[str], needle: str) -> bool:
    """Return True if any plan operator contains the needle."""
    return any(needle in op for op in ops)


def _heap_mode(stages: list[dict], ops: list[str], log: dict) -> str:
    """Return the failure_mode within error_code 'heap'.

    The lever is the same for every mode here; this is for aggregation only.
    """
    if log.get("gc_overhead"):
        return "gc_overhead"
    spill = max((s["spill"] or 0) for s in stages) if stages else 0
    if _plan_has(ops, "BroadcastExchange") and spill == 0:
        return "broadcast_exchange"
    if spill > 0:
        return "shuffle_spill"
    return "generic_heap"


def _skewed_stage(stages: list[dict]) -> tuple[dict, str] | None:
    """Return (stage, why) for the first failed stage that spilled and whose shuffle
    input sits in one partition, or None.

    Skew is uneven *partitions*, so it is read where partitions exist: in a stage that
    reads a shuffle. The heaviest partition must have read at least SKEW_RATIO times the
    bytes of the median other partition. Bytes, not time: see collector.task_read_spread.

    Two shapes are not skew, because more partitions would not move them:

      - a stage that reads no shuffle (the scan side of an aggregate) has no partitions
        to split;
      - a partition that is heavy because its rows are wide, not many (a collect_list of
        a hot key arrives as one row): however the keys are spread, that row stays whole.
        Told by bytes per record SKEW_RATIO times the other partitions'.

    Both are left to the heap branch. Spill is required as before: uneven partitions
    that fit in memory fail for another reason.

    Evidence stored before the byte spread was collected has only task times; for it the
    old test stands (slowest task at least SKEW_RATIO times the median).
    """
    for s in stages:
        if (s.get("spill") or 0) <= 0:
            continue
        if "read_max_bytes" in s:
            top, rest = s.get("read_max_bytes") or 0, s.get("read_rest_bytes") or 0
            if not rest or top < SKEW_RATIO * rest:
                continue
            width = top / max(s.get("read_max_records") or 0, 1)
            width_rest = rest / max(s.get("read_rest_records") or 0, 1)
            if width >= SKEW_RATIO * width_rest:
                continue
            return s, (f"heaviest partition read {top / 2**20:.0f}MB, {top / rest:.0f}x "
                       f"the median {rest / 2**20:.0f}MB of the other "
                       f"{s.get('read_tasks', 0) - 1}")
        mx, md = s.get("task_max_ms") or 0, s.get("task_median_ms") or 0
        if md and mx >= SKEW_RATIO * md:
            return s, f"task max {mx}ms is {mx / md:.0f}x the median {md}ms"
    return None


def _error_content(log: dict) -> tuple[str | None, str | None]:
    """Return the error class and text to record for a failure.

    They are the collector's, except for a log parsed before the collector looked for
    the exception the driver died with: there py4j's wrapper ("An error occurred while
    calling o71.append.") may have been taken as the error. It carries no content; the
    Java exception it wraps is the next one in the log.
    """
    cls, text = log.get("error_class"), log.get("error_text")
    if cls and cls.endswith("Py4JJavaError") and "failing_exception" not in log:
        excs = log.get("exceptions") or []
        at = next((i for i in range(len(excs) - 1, -1, -1)
                   if excs[i]["class"].endswith("Py4JJavaError")), None)
        if at is not None and at + 1 < len(excs):
            return excs[at + 1]["class"], excs[at + 1]["message"]
    return cls, text


def classify(ev: dict) -> dict:
    """Classify collected signals. The first matching branch wins.

    Args:
        ev: the dict returned by collector.collect().

    Returns:
        error_code, failure_mode, evidence lines, error class and text.
    """
    log, hist, cfg = ev["log"], ev["history"], ev["config"]
    stages, ops = hist["failed_stages"], hist["sql_ops"]
    # A pod evicted under node pressure can also exit 137, with no OOMKilled reason.
    # That kill is the node's doing, not this container's limit.
    killed = [e for e in ev["oom_killed"] if e.get("reason") == "OOMKilled" or not _evicted(e)]
    oom_killed = bool(killed)
    exec_jvm_oom = bool(ev["jvm_oom_exit"]) or log["exit52"]
    jvm_oom = exec_jvm_oom or log["jvm_oom"]
    # The error content is the first evidence line, so it survives a wrong branch.
    why: list[str] = []
    error_class, error_text = _error_content(log)
    if error_class:
        why.append(f"{error_class}: {(error_text or '')[:200]}")

    def out(code: str, mode: str | None) -> dict:
        return {"error_code": code, "failure_mode": mode, "evidence": why,
                "error_class": error_class, "error_text": error_text}

    # 1) RLIMIT_AS hit first. The process survives and only raises.
    if log["python_memory_error"]:
        why.append("MemoryError in the driver log (RLIMIT_AS)")
        if cfg["conf"].get("spark.executor.pyspark.memory"):
            why.append(f"pyspark.memory={cfg['conf']['spark.executor.pyspark.memory']}")
        return out("python_mem", "rlimit_memoryerror")

    # 2) The kernel killed the driver's container (137). That ends the job whatever the
    #    executors were doing, and it leaves no exception in the log. The memory was
    #    outside the driver's heap (a heap that is too small throws OutOfMemoryError
    #    instead), so the lever is driver.memoryOverhead. A driver evicted under node
    #    pressure also exits 137; that is the node's doing and is left to pod_evicted.
    driver = ev.get("driver") or {}
    if (driver.get("reason") == "OOMKilled"
            or (driver.get("exit_code") == 137 and not _evicted(driver))):
        why.append(f"driver pod {driver.get('pod_name')} OOMKilled (exit 137)")
        why.append(f"driver memory={cfg.get('driver_memory')} · memoryOverhead="
                   + (cfg.get("driver_overhead")
                      or f"{default_driver_overhead(cfg)} (Spark's default)"))
        return out("driver", "container_sigkill")

    # 3) The kernel killed an executor's container (137), so the memory was outside the
    #    JVM heap.
    #    An OOMKilled executor reports no peaks, so the plan decides Python or not.
    if oom_killed:
        why.append(f"{len(killed)} executor pods OOMKilled (exit 137)")
        if hist["sql_has_python"]:
            why.append("Python operator in the failed SQL plan")
            return out("python_mem", "container_sigkill")
        why.append("no Python operator in the failed SQL plan")
        if cfg.get("executor_overhead"):
            why.append(f"memoryOverhead={cfg['executor_overhead']}")
        return out("jvm_overhead", "container_sigkill")

    # 4) Driver-side failure: the lever is driver.memory, not executor.memory.
    if log["broadcast_build"]:
        why.append("driver log: broadcast build failed")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "broadcast_build")
    if log["max_result_size"]:
        why.append("driver log: spark.driver.maxResultSize exceeded")
        return out("driver", "max_result_size")

    # 5) An OOM with no executor exit 52 means the driver's heap.
    if jvm_oom and not exec_jvm_oom:
        why.append("OutOfMemoryError with no executor exit 52: the driver heap")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "driver_heap")

    # 6) Executor JVM OOM (52). Exit 52 covers every OutOfMemoryError
    #   , so heap and off-heap are told apart by content.
    if exec_jvm_oom:
        why.append("executor exit 52 (JVM OutOfMemoryError)")
        if log.get("offheap_alloc"):
            why.append("off-heap allocation failed, not the heap (Arrow/netty direct memory)")
            # With a batch cap above the heap, raising memory just fails on the next batch.
            if hist["sql_has_python"]:
                why.append("Python operator in the failed SQL plan")
                why.append("arrow.maxBytesPerBatch="
                           f"{cfg['conf'].get('spark.sql.execution.arrow.maxBytesPerBatch')}"
                           f" · executor memory={cfg.get('executor_memory')}")
                return out("python_mem", "arrow_alloc")
            why.append("no Python operator: no verified off-heap lever")
            return out("heap", "offheap_alloc")
        for s in stages:
            if s["num_tasks"] == 1 and not s["shuffle_read"]:
                why.append(f"failed stage {s['stage_id']}.{s['attempt_id']} has one task "
                           f"and no shuffle read")
                # An unsplittable file looks the same, so confirm JDBC from the plan.
                jdbc = next((op for op in ops if "JDBCRelation" in op), None)
                if jdbc:
                    why.append(f"plan: {jdbc}")
                    return out("jdbc_partition", "jdbc_unpartitioned")
                why.append("no JDBC scan in the plan: no verified lever")
                return out("unknown", "unsplit_source")
        # A few partitions hold most of the rows. More heap only helps until the hot
        # partition grows again, so the lever is the partition count. Checked after the
        # single-task read: one task has no spread to measure.
        hit = _skewed_stage(stages)
        if hit:
            s, spread = hit
            why.append(f"failed stage {s['stage_id']}.{s['attempt_id']} {spread} · spill "
                       f"{(s['spill'] or 0) / 2**20:.0f}MB")
            why.append("shuffle.partitions="
                       f"{cfg['conf'].get('spark.sql.shuffle.partitions', 'unset')}"
                       f" · executor memory={cfg.get('executor_memory')}")
            return out("skew_partition", "skew_hot_key")
        if stages:
            s = max(stages, key=lambda x: x["shuffle_read"] or 0)
            why.append(f"failed stage {s['stage_id']} shuffle read "
                       f"{(s['shuffle_read'] or 0) / 2**20:.0f}MB · spill "
                       f"{(s['spill'] or 0) / 2**20:.0f}MB")
        why.append(f"executor memory={cfg.get('executor_memory')}")
        return out("heap", _heap_mode(stages, ops, log))

    # ---- From here on nothing is a memory failure. Every branch below must stay after
    # the memory branches: a dying executor also leaves connection resets, lost files
    # and fetch failures in the log.

    # 7) The job never started: nothing ran, so there is no other signal to weigh.
    hit = _never_started(ev, lambda p: p.get("waiting_reason") in IMAGE_REASONS)
    if hit:
        why.append(f"{hit[0]} pod {hit[1]['pod_name']} is waiting: {hit[1]['waiting_reason']}")
        return out("image_pull", f"{hit[0]}_image")
    hit = _never_started(ev, lambda p: bool(p.get("unschedulable")))
    if hit:
        why.append(f"{hit[0]} pod {hit[1]['pod_name']} is Pending, unschedulable: "
                   f"{hit[1]['unschedulable']}")
        return out("pod_unschedulable", f"{hit[0]}_pending")
    found = patterns.find(log)
    quota = next((t for t in [ev.get("error_message") or "",
                              *(e["message"] for e in log.get("exceptions") or [])]
                  if "exceeded quota" in t), None)
    if quota:
        why.append(f"pod creation refused: {quota[quota.index('exceeded quota'):][:240]}")
        return out("quota_exceeded",
                   "submission" if "exceeded quota" in (ev.get("error_message") or "")
                   else "executor")

    def named(*codes: str) -> dict | None:
        for code in codes:
            if code in found:
                mode, text = found[code]
                why.append(f"matched {code}/{mode}: {text}")
                return out(code, mode)
        return None

    # 8) Deterministic causes first: if the build or the data is wrong, a transient
    #    error seen in the same log does not make a re-run worth it.
    #    commit_state_unknown is here for a different reason: the commit may have
    #    happened, so a re-run could write the data twice.
    res = named("dependency_missing", "data_format", "source_missing", "commit_state_unknown")
    if res:
        return res

    # 9) A pod was evicted or preempted. After the deterministic causes (an evicted
    #    executor is replaced; it rarely is why the job failed) and before the log
    #    patterns it causes itself (fetch failures, heartbeat timeouts, resets).
    gone = [p for p in [ev.get("driver") or {}, *ev["executors"]] if _evicted(p)]
    if gone:
        p = gone[0]
        why.append(f"{len(gone)} pod(s) evicted or preempted; {p['pod_name']}: "
                   f"{p.get('pod_reason') or p.get('disruption')}"
                   f"{' - ' + p['pod_message'] if p.get('pod_message') else ''}")
        return out("pod_evicted", "driver_evicted" if p.get("role") == "driver"
                   else "executor_evicted")

    # 10) Transient causes named by an exception.
    res = named("commit_conflict", "s3_slowdown", "auth_expired", "catalog_unavailable")
    if res:
        return res

    # 11) Non-memory failures with a setting to move. FetchFailed and heartbeat timeouts
    #     are also logged as consequences of an OOM (see above).
    for flag, code, mode in (
        ("kryo_buffer", "serializer_buffer", "kryo_buffer_overflow"),
        ("broadcast_timeout", "broadcast_timeout", "broadcast_wait"),
        ("no_space", "disk_space", "local_disk_full"),
        ("s3_pool", "s3_throttle", "connection_pool_exhausted"),
        ("fetch_failed", "shuffle_fetch", "fetch_failed"),
        ("heartbeat_timeout", "executor_lost", "heartbeat_timeout"),
    ):
        if log.get(flag):
            why.append(f"driver log signal: {flag}")
            return out(code, mode)

    # 12) A bare network error. Last of the retry kinds: when a fetch failure or a
    #     heartbeat timeout is also there, the reset is their echo.
    res = named("network_transient")
    if res:
        return res

    # 13) No resource signal but an error class or known exception: config cannot fix it.
    #     Every exception is extracted, so this must stay last or it catches broadcast OOM.
    if log.get("non_resource_class") or log.get("non_resource_exception"):
        mode = log.get("non_resource_class") or log.get("non_resource_exception")
        why.append("no resource signal: not OOMKilled, exit 52, MemoryError, disk or broadcast")
        return out("non_resource", mode)

    # 14) The driver failed with no executors at all.
    if (ev.get("driver") or {}).get("exit_code") not in (0, None) and not ev["executors"]:
        why.append("the driver failed with no executors")
        return out("driver", "driver_only")

    # No branch matched. Keep the error content: this row is a human's work queue.
    why.append("no signal matched any rule")
    for e in (log.get("exceptions") or [])[:5]:
        why.append(f"exception {e['class']}: {e['message'][:160]}")
    return out("unknown", None)


def _mib(v) -> int:
    """Spark memory setting ('640m', '1g', '512') -> MiB; a bare number is MiB. 0 if unreadable."""
    t = str(v or "").strip().lower()
    mult = {"k": 1 / 1024, "m": 1, "g": 1024, "t": 1024 * 1024}
    try:
        return int(float(t[:-1]) * mult[t[-1]]) if t[-1:] in mult else int(float(t))
    except ValueError:
        return 0


def default_driver_overhead(cfg: dict) -> str:
    """Return the memoryOverhead Spark gives a driver that sets none, as '<n>m'.

    max(minMemoryOverhead, factor x driver memory): the floor is 384MiB; the factor is
    0.1, or 0.4 on Kubernetes for a non-JVM (Python, R) application, unless the job sets
    one. Without it a rule would take "unset" for "below every step" and could suggest
    less than the driver already had.
    """
    conf = cfg.get("conf") or {}
    factor = (conf.get("spark.driver.memoryOverheadFactor")
              or conf.get("spark.kubernetes.memoryOverheadFactor"))
    try:
        factor = float(factor)
    except (TypeError, ValueError):
        factor = 0.4 if cfg.get("app_type") in ("Python", "R") else 0.1
    floor = _mib(conf.get("spark.driver.minMemoryOverhead")) or 384
    memory = _mib(cfg.get("driver_memory")) or 1024            # Spark's default is 1g
    return f"{max(floor, int(memory * factor))}m"


def default_value(path: str, cfg: dict) -> str | None:
    """Return the value Spark applies to a rule's target_path the job did not set, if
    this job type knows it. Only driver.memoryOverhead today."""
    return default_driver_overhead(cfg) if path == "driver.memoryOverhead" else None


def current_value(path: str, cfg: dict):
    """Return the failed run's current value for a rule's target_path.

    Args:
        path: 'executor.memory', 'conf.<key>' or 'env.<key>'.
        cfg: the config snapshot from the SparkApplication CR.
    """
    if path.startswith("conf."):
        return cfg["conf"].get(path[len("conf."):])
    if path.startswith("env."):
        return cfg["env"].get(path[len("env."):])
    section, key = path.split(".", 1)
    return cfg.get(f"{section}_{'overhead' if key == 'memoryOverhead' else key}")
