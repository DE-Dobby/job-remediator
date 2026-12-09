"""Would the changed setting still fit on a node?

An executor pod stays Pending forever if its memory request exceeds what the most
spacious node has free, so that suggestion must stop the retries instead.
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


def node_free_mb() -> int:
    """Return the free memory in MiB of the most spacious schedulable node.

    allocatable alone is not enough: the requests of running pods have to be subtracted
    to get the memory an executor could actually be given.
    """
    nodes = collector.kubectl_json("get", "nodes").get("items", [])
    free = {}
    for n in nodes:
        if any(t.get("effect") == "NoSchedule" for t in (n["spec"].get("taints") or [])):
            continue
        free[n["metadata"]["name"]] = _k8s_mb(n["status"]["allocatable"].get("memory"))

    pods = collector.kubectl_json(
        "get", "pods", "-A",
        "--field-selector=status.phase!=Succeeded,status.phase!=Failed").get("items", [])
    for p in pods:
        node = p["spec"].get("nodeName")
        if node not in free:
            continue
        for c in p["spec"].get("containers", []):
            req = ((c.get("resources") or {}).get("requests") or {}).get("memory")
            free[node] -= _k8s_mb(req)

    best = max(free.values(), default=0)
    return max(0, best - config.NODE_HEADROOM_MB)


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


def exceeds_node(cfg: dict, path: str, value: str) -> int | None:
    """Return the node's free MiB if applying this value would not fit, else None.

    A free value of 0 means the nodes could not be read; nothing is concluded from it.
    """
    free = node_free_mb()
    if free and executor_total_mb(cfg, path, value) > free:
        return free
    return None
