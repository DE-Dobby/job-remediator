"""Rule sets for the experiments: the repo's seed rules (tests/fixtures/rules.json) with
named changes applied. Each change is one hypothesis from a failure seen on dev cases;
docs/config-validation.md lists them with before/after.

    python -m config_validation.rule_variants v1 > $DATA/rules/v1.json

v1 - v3 are applied to the seed as it was before the first validation (rules/v0.json in the
data directory); the seed in the repo already has them (it is `final`). v4* are applied to
the repo's seed as it is.
"""
from __future__ import annotations

import copy
import json
import sys

from config_validation import harness as h

MEM_STEP = {"round": "256m", "factor": 1.5, "ceiling": "64g", "max_factor": 4}


def _rule(rules, **kw):
    return next(r for r in rules if all(r.get(k) == v for k, v in kw.items()))


def base() -> dict:
    return json.loads((h.ROOT / "tests/fixtures/rules.json").read_text())


def v1(d: dict) -> dict:
    """Failed-lever fallback and the broadcast threshold:
    1. skew_partition: after the partition count was moved once and the failure came back,
       raise executor memory (a hot key cannot be split by more partitions).
    2. driver, a failed broadcast build when the job declares the broadcast threshold:
       lower the threshold before raising driver memory; at -1 fall through to memory."""
    rs = d["rules"]
    sp = _rule(rs, error_code="skew_partition")
    sp["condition"] = "not_moved:conf.spark.sql.shuffle.partitions"
    nid = max(r["rule_id"] for r in rs) + 1
    rs.append({**sp, "rule_id": nid, "condition": None, "target_path": "executor.memory",
               "direction": "up", "step_default": None, "step_by": copy.deepcopy(MEM_STEP),
               "priority": 2})
    drv = _rule(rs, error_code="driver", target_path="driver.memory")
    rs.append({**drv, "rule_id": nid + 1,
               "condition": "mode:broadcast_build&conf_set:spark.sql.autoBroadcastJoinThreshold",
               "target_path": "conf.spark.sql.autoBroadcastJoinThreshold", "direction": "down",
               "steps": ["104857600", "10485760", "-1"], "step_by": None,
               "step_default": "10485760", "fall_through": True, "priority": 0})
    # rules are read per error code in list order: the new driver rule must precede
    # the plain driver.memory one
    rs.sort(key=lambda r: (r["error_code"], r.get("priority", 5) if r["rule_id"] > 53 else
                           (0 if r["condition"] else 5)))
    return d


def v2(d: dict) -> dict:
    """v1 and a memory step of 2 instead of 1.5 (heap, driver, and the fallback)."""
    d = v1(d)
    for r in d["rules"]:
        if r["target_path"] in ("executor.memory", "driver.memory") and r.get("step_by"):
            r["step_by"]["factor"] = 2
    return d


def v3(d: dict) -> dict:
    """v1 and python_mem on a container kill: a job that declares the Arrow batch cap gets it
    lowered (the batch is its memory); otherwise executor.memoryOverhead is raised, because
    the Python process lives in the container's overhead and a batch cap it never raised
    has nothing left to lower."""
    d = v1(d)
    rs = d["rules"]
    batch = next(r for r in rs if r["error_code"] == "python_mem" and r["condition"] is None)
    ovh = next(r for r in rs if r["error_code"] == "jvm_overhead")
    nid = max(r["rule_id"] for r in rs) + 1
    declared = {**batch, "rule_id": nid, "condition": "mode:container_sigkill&conf_set:spark.sql.execution.arrow.maxBytesPerBatch",
                "fall_through": True}
    batch["priority"] = 4
    rs.append(declared)
    rs.append({**ovh, "rule_id": nid + 1, "error_code": "python_mem",
               "condition": "mode:container_sigkill", "priority": 3})
    # order within python_mem: arrow_alloc, pyspark.memory, declared batch, overhead, default batch
    order = {None: 4}
    def key(r):
        if r["error_code"] != "python_mem":
            return (r["error_code"], 0)
        c = r["condition"]
        rank = {"mode:arrow_alloc": 0, "conf_set:spark.executor.pyspark.memory": 1,
                "mode:container_sigkill&conf_set:spark.sql.execution.arrow.maxBytesPerBatch": 2,
                "mode:container_sigkill": 3}.get(c, 4)
        return (r["error_code"], rank)
    rs.sort(key=lambda r: (key(r)[0], key(r)[1]) if r["error_code"] == "python_mem"
           else (r["error_code"], 0))
    return d


def _insert_first(rules: list, code: str, rule: dict) -> None:
    """Put `rule` before every rule of the same error_code (rules are read in list order)."""
    at = next(i for i, r in enumerate(rules) if r["error_code"] == code)
    rules.insert(at, rule)


def _next_id(rules: list) -> int:
    return max(r["rule_id"] for r in rules) + 1


def v4_result_size(d: dict) -> dict:
    """driver, `spark.driver.maxResultSize` exceeded (mode max_result_size): raise that limit
    (doubling, never `0`), and only when it has no step left go on to driver.memory."""
    rs = d["rules"]
    drv = _rule(rs, error_code="driver", target_path="driver.memory")
    _insert_first(rs, "driver", {**drv, "rule_id": _next_id(rs), "condition": "mode:max_result_size",
                                 "target_path": "conf.spark.driver.maxResultSize",
                                 "step_default": "1g", "fall_through": True,
                                 "step_by": {"round": "256m", "factor": 2, "ceiling": "16g",
                                             "max_factor": 8}})
    return d


def v4_skew(d: dict) -> dict:
    """skew_partition, a hot key (mode skew_hot_key): the executor heap first, since more
    partitions cannot split one key; the partition count stays first for every other mode."""
    rs = d["rules"]
    mem = _rule(rs, error_code="skew_partition", target_path="executor.memory")
    _insert_first(rs, "skew_partition", {**mem, "rule_id": _next_id(rs), "condition": "mode:skew_hot_key"})
    return d


def v5(d: dict) -> dict:
    """v4 and a memory step of 2 instead of 1.5 for the executor and driver heaps: two steps
    then reach the 4x cap in the three attempts there are (1.5 needs four)."""
    d = v4(d)
    for r in d["rules"]:
        if r["target_path"] in ("executor.memory", "driver.memory") and r.get("step_by"):
            r["step_by"]["factor"] = 2
    return d


def v4(d: dict) -> dict:
    return v4_skew(v4_result_size(d))


VARIANTS = {"v0": lambda d: d, "v1": v1, "v2": v2, "v3": v3, "v4": lambda d: v4(d), "v5": v5,
            "v4_result_size": v4_result_size, "v4_skew": v4_skew}

if __name__ == "__main__":
    json.dump(VARIANTS[sys.argv[1]](base()), sys.stdout, indent=1)
