"""Would the changed setting still fit on a node?

An executor pod stays Pending forever if its memory request exceeds what the largest
node can hold, so that suggestion must stop the retries instead. A value that only does
not fit right now, because other pods hold the memory, is not stopped: it is scheduled
when they finish.
"""
from __future__ import annotations

from remediator import config, rules
from remediator.jobtypes.spark import collector

_K8S_UNIT = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40,
             "K": 10**3, "M": 10**6, "G": 10**9, "T": 10**12}


def _k8s_mb(v: str | None) -> int:
    """k8s quantity ('3584Mi', '1Gi') → MiB.

    rules._num must not be used here: '1m' is 1MiB to Spark but a milli-unit to k8s.
    """
    if not v:
        return 0
    t = str(v).strip()
    for suf, mul in _K8S_UNIT.items():
        if t.endswith(suf):
            try:
                return int(float(t[: -len(suf)]) * mul / 2**20)
            except ValueError:
                return 0
    try:
        return int(float(t) / 2**20)
    except ValueError:
        return 0


def node_capacity_mb() -> int:
    """Return the memory in MiB a pod could be given on the largest schedulable node.

    It is the node's allocatable memory less the headroom left to the system
    (REMEDIATOR_NODE_HEADROOM_MB), i.e. what fits when nothing else runs there. What is
    free at this moment is deliberately not read: pods of other jobs come and go, and a
    value that does not fit now fits once they have finished. The check is only for a
    value that can never fit.

    Returns 0 if no node could be read.
    """
    nodes = collector.kubectl_json("get", "nodes").get("items", [])
    sizes = [_k8s_mb(n["status"]["allocatable"].get("memory")) for n in nodes
             if not any(t.get("effect") == "NoSchedule"
                        for t in (n["spec"].get("taints") or []))]
    return max(0, max(sizes, default=0) - config.NODE_HEADROOM_MB)


def _spark_mib(v) -> int:
    """Spark memory setting ('640m', '1g', '512') → MiB. A bare number is MiB."""
    if v in (None, ""):
        return 0
    t = str(v).strip().lower()
    try:
        return int(float(t))
    except ValueError:
        n = rules._num(t)
        return int(n / 2**20) if n else 0


def default_overhead_mb(cfg: dict, memory_mb: int) -> int:
    """Return the memoryOverhead Spark uses when the job does not set one.

    Spark takes max(minMemoryOverhead, factor x executor memory). The floor is 384MiB.
    The factor is 0.1, or 0.4 on Kubernetes for a non-JVM (Python, R) application,
    unless the job sets a factor itself.
    """
    conf = cfg.get("conf") or {}
    factor = (conf.get("spark.executor.memoryOverheadFactor")
              or conf.get("spark.kubernetes.memoryOverheadFactor"))
    try:
        factor = float(factor)
    except (TypeError, ValueError):
        factor = 0.4 if cfg.get("app_type") in ("Python", "R") else 0.1
    floor = _spark_mib(conf.get("spark.executor.minMemoryOverhead")) or 384
    return max(floor, int(memory_mb * factor))


def executor_total_mb(cfg: dict, path: str, value: str) -> int:
    """Return the executor container's memory request in MiB once the value is applied.

    The container asks for memory + memoryOverhead + pyspark.memory.

    Args:
        cfg: the failed run's config snapshot.
        path: the lever's target_path.
        value: the value the suggestion would set.
    """
    conf = cfg.get("conf") or {}
    parts = {
        "executor.memory": cfg.get("executor_memory") or conf.get("spark.executor.memory"),
        "executor.memoryOverhead": (cfg.get("executor_overhead")
                                    or conf.get("spark.executor.memoryOverhead")),
        "conf.spark.executor.pyspark.memory": conf.get("spark.executor.pyspark.memory"),
    }
    if path in parts:
        parts[path] = value
    memory = _spark_mib(parts["executor.memory"]) or 1024      # Spark's default is 1g
    overhead = parts["executor.memoryOverhead"]
    overhead_mb = _spark_mib(overhead) if overhead else default_overhead_mb(cfg, memory)
    return memory + overhead_mb + _spark_mib(parts["conf.spark.executor.pyspark.memory"])


def driver_total_mb(cfg: dict, path: str, value: str) -> int:
    """Return the driver container's memory request in MiB once the value is applied:
    driver memory + memoryOverhead (Spark's default when the job sets none)."""
    from remediator.jobtypes.spark import classifier
    cfg = dict(cfg)
    if path == "driver.memory":
        cfg["driver_memory"] = value
    elif path == "driver.memoryOverhead":
        cfg["driver_overhead"] = value
    memory = _spark_mib(cfg.get("driver_memory")) or 1024      # Spark's default is 1g
    overhead = cfg.get("driver_overhead") or classifier.default_driver_overhead(cfg)
    return memory + _spark_mib(overhead)


def exceeds_node(cfg: dict, path: str, value: str) -> int | None:
    """Return the largest node's capacity in MiB if this value could never fit, else None.

    A driver.* setting is checked against the driver's container, anything else against
    the executor's. A capacity of 0 means the nodes could not be read; nothing is
    concluded from it.
    """
    capacity = node_capacity_mb()
    total = (driver_total_mb if path.startswith("driver.") else executor_total_mb)(
        cfg, path, value)
    if capacity and total > capacity:
        return capacity
    return None
