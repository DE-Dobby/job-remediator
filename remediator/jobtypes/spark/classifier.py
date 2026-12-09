"""Turn the signals collected for a failed SparkApplication into an error_code and a
failure_mode.

error_code is the lever unit, failure_mode is for aggregation.
Classification lives in code; remediation rules live in Postgres (see rules.py).
"""
from __future__ import annotations

SKEW_RATIO = 5          # task max / median at or above this counts as skew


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


def _skewed_stage(stages: list[dict]) -> dict | None:
    """Return the first failed stage that spilled and whose slowest task took at least
    SKEW_RATIO times the median, or None.

    Both are needed: a long task alone may be a slow source, and spill alone is an
    evenly large shuffle.
    """
    for s in stages:
        mx, md = s.get("task_max_ms") or 0, s.get("task_median_ms") or 0
        if (s.get("spill") or 0) > 0 and md and mx >= SKEW_RATIO * md:
            return s
    return None


def classify(ev: dict) -> dict:
    """Classify collected signals. The first matching branch wins.

    Args:
        ev: the dict returned by collector.collect().

    Returns:
        error_code, failure_mode, evidence lines, error class and text.
    """
    log, hist, cfg = ev["log"], ev["history"], ev["config"]
    stages, ops = hist["failed_stages"], hist["sql_ops"]
    oom_killed = bool(ev["oom_killed"])
    exec_jvm_oom = bool(ev["jvm_oom_exit"]) or log["exit52"]
    jvm_oom = exec_jvm_oom or log["jvm_oom"]
    # The error content is the first evidence line, so it survives a wrong branch.
    why: list[str] = []
    if log.get("error_class"):
        why.append(f"{log['error_class']}: {(log.get('error_text') or '')[:200]}")

    def out(code: str, mode: str | None) -> dict:
        return {"error_code": code, "failure_mode": mode, "evidence": why,
                "error_class": log.get("error_class"), "error_text": log.get("error_text")}

    # 1) RLIMIT_AS hit first. The process survives and only raises.
    if log["python_memory_error"]:
        why.append("MemoryError in the driver log (RLIMIT_AS)")
        if cfg["conf"].get("spark.executor.pyspark.memory"):
            why.append(f"pyspark.memory={cfg['conf']['spark.executor.pyspark.memory']}")
        return out("python_mem", "rlimit_memoryerror")

    # 2) The kernel killed the container (137), so the memory was outside the JVM heap.
    #    An OOMKilled executor reports no peaks, so the plan decides Python or not.
    if oom_killed:
        why.append(f"{len(ev['oom_killed'])} executor pods OOMKilled (exit 137)")
        if hist["sql_has_python"]:
            why.append("Python operator in the failed SQL plan")
            return out("python_mem", "container_sigkill")
        why.append("no Python operator in the failed SQL plan")
        if cfg.get("executor_overhead"):
            why.append(f"memoryOverhead={cfg['executor_overhead']}")
        return out("jvm_overhead", "container_sigkill")

    # 3) Driver-side failure: the lever is driver.memory, not executor.memory.
    if log["broadcast_build"]:
        why.append("driver log: broadcast build failed")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "broadcast_build")
    if log["max_result_size"]:
        why.append("driver log: spark.driver.maxResultSize exceeded")
        return out("driver", "max_result_size")

    # 4) An OOM with no executor exit 52 means the driver's heap.
    if jvm_oom and not exec_jvm_oom:
        why.append("OutOfMemoryError with no executor exit 52: the driver heap")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "driver_heap")

    # 5) Executor JVM OOM (52). Exit 52 covers every OutOfMemoryError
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
        s = _skewed_stage(stages)
        if s:
            why.append(f"failed stage {s['stage_id']}.{s['attempt_id']} task max "
                       f"{s['task_max_ms']}ms is {s['task_max_ms'] / s['task_median_ms']:.0f}x "
                       f"the median {s['task_median_ms']}ms · spill "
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

    # 6) Non-memory failures. FetchFailed and heartbeat timeouts are also logged as
    #    consequences of an OOM, so this must stay after the memory branches.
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

    # 7) No resource signal but an error class or known exception: config cannot fix it.
    #    Every exception is extracted, so this must stay last or it catches broadcast OOM.
    if log.get("non_resource_class") or log.get("non_resource_exception"):
        mode = log.get("non_resource_class") or log.get("non_resource_exception")
        why.append("no resource signal: not OOMKilled, exit 52, MemoryError, disk or broadcast")
        return out("non_resource", mode)

    # 8) The driver failed with no executors at all.
    if (ev.get("driver") or {}).get("exit_code") not in (0, None) and not ev["executors"]:
        why.append("the driver failed with no executors")
        return out("driver", "driver_only")

    # No branch matched. Keep the error content: this row is a human's work queue.
    why.append("no signal matched any rule")
    for e in (log.get("exceptions") or [])[:5]:
        why.append(f"exception {e['class']}: {e['message'][:160]}")
    return out("unknown", None)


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
