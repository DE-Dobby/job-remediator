"""The Spark node-capacity check: the executor container's memory request."""
import pytest

from remediator import kube
from remediator.jobtypes.spark import JOB_TYPE, capacity
from tests.kubefake import FakeKube


# Totals measured on the cluster for a PySpark job with no memoryOverhead set
# (the comment above the 'heap' rule in infra/sql/02-ops-seed.sql).
@pytest.mark.parametrize("memory,total", [
    ("512m", 896), ("640m", 1024), ("1g", 1433), ("1280m", 1792), ("1536m", 2150),
])
def test_unset_overhead_uses_sparks_default(evidence, memory, total):
    cfg = evidence("jdbc_single_partition")["config"]
    assert cfg["executor_overhead"] is None and cfg["app_type"] == "Python"
    assert capacity.executor_total_mb(cfg, "executor.memory", memory) == total


def test_jvm_application_uses_the_smaller_factor(evidence):
    cfg = evidence("jdbc_single_partition")["config"]
    cfg["app_type"] = "Scala"
    assert capacity.executor_total_mb(cfg, "executor.memory", "8g") == 8192 + 819
    assert capacity.executor_total_mb(cfg, "executor.memory", "1g") == 1024 + 384   # floor
    del cfg["app_type"]                      # evidence stored before app_type was collected
    assert capacity.executor_total_mb(cfg, "executor.memory", "8g") == 8192 + 819


def test_factor_set_by_the_job_wins(evidence):
    cfg = evidence("jdbc_single_partition")["config"]
    cfg["conf"]["spark.executor.memoryOverheadFactor"] = "0.5"
    assert capacity.executor_total_mb(cfg, "executor.memory", "2g") == 2048 + 1024


def test_explicit_overhead_and_pyspark_memory_are_added(evidence):
    cfg = evidence("udf_pyspark_memory")["config"]              # 640m + 640m + 256m
    assert capacity.executor_total_mb(cfg, "driver.memory", "2g") == 1536
    assert capacity.executor_total_mb(cfg, "conf.spark.executor.pyspark.memory", "1g") == 2304
    assert capacity.executor_total_mb(cfg, "executor.memoryOverhead", "1g") == 640 + 1024 + 256


def test_blocked_when_the_total_exceeds_the_largest_nodes_capacity(evidence, monkeypatch):
    cfg = evidence("jdbc_single_partition")["config"]
    monkeypatch.setattr(capacity, "node_capacity_mb", lambda: 1400)
    why = JOB_TYPE.blocked(cfg, "executor.memory", "1g")        # 1433MiB with the default overhead
    assert why == ("executor.memory=1g exceeds the largest node's capacity (1400MiB): "
                   "the pod would stay Pending forever")
    assert JOB_TYPE.blocked(cfg, "executor.memory", "640m") is None


def test_unreadable_nodes_block_nothing(evidence, monkeypatch):
    monkeypatch.setattr(capacity, "node_capacity_mb", lambda: 0)
    assert JOB_TYPE.blocked(evidence("skew_agg")["config"], "executor.memory", "64g") is None


def _node(name, memory, taints=None):
    return {"metadata": {"name": name}, "spec": {"taints": taints or []},
            "status": {"allocatable": {"memory": memory}}}


def _cluster(monkeypatch, nodes, pods=()):
    """Answer the collector's cluster calls from these nodes and running pods."""
    fake = FakeKube()
    fake.nodes = list(nodes)
    fake.pods = {("spark", f"busy-{i}"): {"metadata": {"name": f"busy-{i}"}, **p}
                 for i, p in enumerate(pods)}
    monkeypatch.setattr(kube, "client", lambda: fake)
    monkeypatch.setattr(capacity.config, "NODE_HEADROOM_MB", 600)
    return fake.calls


def test_capacity_is_the_largest_schedulable_nodes_allocatable_less_headroom(monkeypatch):
    _cluster(monkeypatch, [
        _node("server", "24Gi", [{"effect": "NoSchedule", "key": "control-plane"}]),
        _node("agent-0", "3584Mi"), _node("agent-1", "2048Mi")])
    assert capacity.node_capacity_mb() == 3584 - 600


def test_pods_running_at_judgment_time_do_not_shrink_the_capacity(evidence, monkeypatch):
    """Two jobs side by side: the other job's pods hold most of both nodes right now.
    The adjustment still fits an empty node, so it is not stopped."""
    busy = [{"spec": {"nodeName": n, "containers": [
        {"resources": {"requests": {"memory": "2457Mi"}}}]}} for n in ("agent-0", "agent-1")]
    asked = _cluster(monkeypatch, [_node("agent-0", "3584Mi"), _node("agent-1", "3584Mi")], busy)
    cfg = evidence("udf_pyspark_memory")["config"]              # 640m + 640m + pyspark
    assert JOB_TYPE.blocked(cfg, "conf.spark.executor.pyspark.memory", "512m") is None
    assert asked and all(a == ("list_nodes",) for a in asked)   # pods are not even read
    # ... while a value no node could ever hold is still stopped.
    assert JOB_TYPE.blocked(cfg, "conf.spark.executor.pyspark.memory", "2g") == (
        "conf.spark.executor.pyspark.memory=2g exceeds the largest node's capacity "
        "(2984MiB): the pod would stay Pending forever")


def test_no_schedulable_node_blocks_nothing(evidence, monkeypatch):
    _cluster(monkeypatch, [_node("server", "24Gi", [{"effect": "NoSchedule"}])])
    assert capacity.node_capacity_mb() == 0
    assert JOB_TYPE.blocked(evidence("skew_agg")["config"], "executor.memory", "64g") is None


@pytest.mark.parametrize("quantity,mib", [("3584Mi", 3584), ("1Gi", 1024), ("2097152Ki", 2048),
                                          ("1073741824", 1024), (None, 0), ("junk", 0)])
def test_k8s_quantity(quantity, mib):
    assert capacity._k8s_mb(quantity) == mib
