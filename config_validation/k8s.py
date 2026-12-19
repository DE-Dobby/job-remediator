"""The same experiments on the k3d + spark-operator stack (Docker), where memory limits are
real cgroups: an executor pod over its limit is OOMKilled (exit 137), which Standalone on
a Mac cannot show. The remediator side is the real Kubernetes collector (pod exit codes,
History Server) on top of core.judge with the in-memory ledger; the submit side is
faults/submit.py's own manifest builder, with the settings the ledger holds applied as
`--set` (what RemediatedSparkJob does to its SparkApplication).

    kubectl --context k3d-spark-ar -n spark port-forward svc/spark-history-server 28080:18080 &
    python -m config_validation.k8s oracle --cases U1,W1
    python -m config_validation.k8s run --name k8s-dev --cases U1,W1 [--arms ours,retry3,...]
"""
from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import sys
import time

import yaml

from config_validation import harness as h

ROOT = h.ROOT
sys.path.insert(0, str(ROOT / "faults"))
import submit  # noqa: E402  (faults/submit.py)

CFG = yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())
OV, PM, MB = "executor.memoryOverhead", "conf.spark.executor.pyspark.memory", \
    "conf.spark.sql.execution.arrow.maxBytesPerBatch"
CASES: dict[str, dict] = {}


def add(id, hold, payload, rec, split, knobs, batch=None, extra=None, timeout=420):
    start = {"executor.memory": "512m", OV: "384m",
             "conf.spark.sql.execution.arrow.maxRecordsPerBatch": str(rec), **(extra or {})}
    if batch:
        start[MB] = batch
    CASES[id] = dict(id=id, family=id[0], job="cv_udf_hold", split=split,
                     level=hold or batch, env={"HOLD_MB": str(hold), "PAYLOAD": str(payload),
                                               "ROWS": "400000"},
                     start=start, knobs=knobs, expect="python_mem|jvm_overhead", runtime="k3d",
                     timeout=timeout)


# U: the Python task holds HOLD_MB that no batch setting shrinks; V... W: the batch is the
# memory (20 KB rows, 100000 per batch), a smaller batch fixes it
for i, (hold, split) in enumerate([(300, "dev"), (500, "dev"), (800, "heldout")], 1):
    add(f"U{i}", hold, 2000, 10000, split,
        {OV: ["512m", "768m", "1g", "1536m", "2g"], PM: ["512m", "1g", "2g"]})
# W3 hung, and its first reading was a Python hang, which the evidence did not support (docs/config-validation.md): it
# is dev now; W4 and W5 are fresh held-out cases of the same shape, made before that check
for i, (batch, pay, rec, split) in enumerate([("512m", 20000, 100000, "dev"),
                                              ("1g", 20000, 100000, "dev"),
                                              ("2g", 20000, 100000, "dev"),
                                              ("3g", 20000, 150000, "heldout"),
                                              ("2g", 30000, 100000, "heldout")], 1):
    add(f"W{i}", 0, pay, rec, split,
        {OV: ["768m", "1g", "1536m", "2g"], MB: ["256m", "64m", "16m"]}, batch=batch)


# L: the same memory holder, but Spark may fail a task 100 times: the executor is killed
# (OOMKilled), replaced and killed again until the scheduler's deadline passes. The run is
# judged as a timeout, with the application still running (harness deadline 120 s).
for i, (hold, split) in enumerate([(600, "dev"), (800, "dev"), (700, "heldout"),
                                   (900, "heldout")], 1):
    add(f"L{i}", hold, 2000, 10000, split,
        {OV: ["512m", "768m", "1g", "1536m", "2g"], PM: ["512m", "1g", "2g"]},
        extra={"conf.spark.task.maxFailures": "100",
               "conf.spark.executor.maxNumFailures": "1000"}, timeout=120)


def _spec(case: dict, cfg: dict) -> dict:
    sets = [f"env.{k}={v}" for k, v in case["env"].items()]
    for k, v in {**case["start"], **cfg}.items():
        sets.append(f"{k}={v}")
    return submit.resolve(CFG, case["job"], sets)


def cost(spec: dict, seconds: float) -> dict:
    ex, dr = spec["executor"], spec["driver"]
    pm = h.mib(spec.get("conf", {}).get("spark.executor.pyspark.memory", "0m"))
    exec_mb = h.mib(ex["memory"]) + h.mib(ex.get("memoryOverhead", "384m")) + pm
    gb = (ex["instances"] * exec_mb + h.mib(dr["memory"])) / 1024
    cores = ex["instances"] * ex["cores"] + dr["cores"]
    return {"core_h": cores * seconds / 3600, "gb_h": gb * seconds / 3600}


def run_once(case: dict, cfg: dict, name: str, timeout: int | None = None) -> dict:
    spec = _spec(case, cfg)
    manifest = submit.build_manifest(CFG, case["job"], spec, name, {})
    submit.sync_jobs_configmap()
    submit.kubectl("apply", "-f", "-", stdin=yaml.safe_dump(manifest))
    t0 = time.time()
    state, _ = submit.wait(name, timeout or case.get("timeout", 420))
    secs = time.time() - t0
    return {"state": state, "ok": state == "COMPLETED", "seconds": round(secs, 1),
            **cost(spec, secs)}


def run_raw(case: dict, cfg: dict, tag: str) -> dict:
    name = f"cv-{tag}-{int(time.time()) % 100000}".lower().replace("_", "-")[:60]
    r = run_once(case, cfg, name)
    submit.kubectl("-n", submit.NAMESPACE, "delete", "sparkapplication", name,
                   "--wait=false", check=False)
    return {**r, "rc": 0 if r["ok"] else 1, "cfg": cfg}


def oracle(case: dict) -> dict:
    out = {"case": case["id"], "start": case["start"], "knobs": {}}
    r0 = run_raw(case, {}, f"{case['id']}-start")
    out["start_ok"] = r0["ok"]
    for knob, grid in case["knobs"].items():
        runs = []
        # weakest to strongest setting: a batch cap gets stronger as it gets smaller
        for v in sorted(grid, key=lambda x: -h.mib(x) if knob == MB else h.mib(x)):
            r = run_raw(case, {knob: v}, f"{case['id']}-{knob.split('.')[-1][:8]}-{v}")
            runs.append({"value": v, "ok": r["ok"], "seconds": r["seconds"],
                         "gb_h": r["gb_h"], "core_h": r["core_h"]})
            print(case["id"], knob, v, r["ok"], r["seconds"], flush=True)
        ok = [r for r in runs if r["ok"]]
        out["knobs"][knob] = {"runs": runs, "min_ok": ok[0]["value"] if ok else None}
    out["fixers"] = [k for k, v in out["knobs"].items() if v["min_ok"] is not None]
    return out


def run_loop(case: dict, tag: str, rules_file=None, max_tries: int = 3) -> dict:
    """The remediator loop on the cluster: overrides from the ledger -> SparkApplication
    -> Kubernetes collector -> core.judge."""
    from remediator import config
    core, jt = h._setup(rules_file, h.DATA / "runs" / "k8s-tasklogs", max_tries)
    config.SPARK_COLLECTOR = "kubernetes"
    config.HISTORY_URL = "http://127.0.0.1:28080/api/v1"
    config.KUBE_CONTEXT = submit.CONTEXT
    attempts, decision = [], None
    for n in range(1, max_tries + 1):
        label = (case["job"] + "-" + case["id"]).lower().replace("_", "-")
        run = core.RunIdentity(label, f"cv-{tag}".lower(), n, scheduler="cv",
                               workflow_id="cv", task_id=label)
        settings = core.overrides_for(run, log=lambda m: None)
        name = jt.unit_name(run)
        r = run_once(case, settings, name)
        core.record_attempt(run, settings, r["ok"], log=lambda m: None)
        rec = {"attempt": n, "rc": 0 if r["ok"] else 1, "seconds": r["seconds"],
               "settings": settings, "core_h": r["core_h"], "gb_h": r["gb_h"]}
        attempts.append(rec)
        if r["ok"]:
            submit.kubectl("-n", submit.NAMESPACE, "delete", "sparkapplication", name,
                           "--wait=false", check=False)
            break
        # a run that is still going when the harness's deadline passes is judged the way the
        # scheduler's timeout is: with signal="timeout", while the application is still there
        decision = core.judge(run, log=lambda m: None, jev_client=None, llm_client=None,
                              signal="timeout" if r["state"] == "TIMEOUT" else None)
        last = core.ledger.decisions[-1] if core.ledger.decisions else {}
        rec.update(error_code=decision.error_code, action=decision.action,
                   applied=decision.applied, reason=decision.reason[:300],
                   mode=last.get("failure_mode"), evidence=last.get("evidence"))
        submit.kubectl("-n", submit.NAMESPACE, "delete", "sparkapplication", name,
                       "--wait=false", check=False)
        if not decision.retry:
            break
    ok = attempts[-1]["rc"] == 0
    return {"ok": ok, "attempts": len(attempts), "records": attempts,
            "final_cfg": {**case["start"], **attempts[-1]["settings"]} if ok else None,
            "seconds": round(sum(a["seconds"] for a in attempts), 1),
            "core_h": sum(a["core_h"] for a in attempts), "gb_h": sum(a["gb_h"] for a in attempts),
            "stopped": None if ok else (decision.reason[:200] if decision else None)}


def main(argv=None) -> None:
    from config_validation import experiment as ex
    ap = argparse.ArgumentParser()
    ap.add_argument("op", choices=["oracle", "run"])
    ap.add_argument("--cases", required=True)
    ap.add_argument("--name", default="k8s")
    ap.add_argument("--arms", default="ours,retry3,double,maxcfg,oracle")
    ap.add_argument("--rules")
    ap.add_argument("--max-tries", type=int, default=3)
    a = ap.parse_args(argv)
    for cid in a.cases.split(","):
        case = CASES[cid]
        if a.op == "oracle":
            d = h.DATA / "oracle"
            d.mkdir(parents=True, exist_ok=True)
            r = oracle(case)
            (d / f"{cid}.json").write_text(json.dumps(r, indent=1))
            print(cid, r["fixers"], {k: v["min_ok"] for k, v in r["knobs"].items()}, flush=True)
            continue
        orc = ex.oracle_of(cid)
        out = h.DATA / "results"
        out.mkdir(parents=True, exist_ok=True)
        for arm in a.arms.split(","):
            if arm == "ours":
                r = run_loop(case, f"{a.name}-{cid}", a.rules, a.max_tries)
                rec = {k: r[k] for k in ("ok", "attempts", "final_cfg", "seconds", "core_h",
                                         "gb_h", "stopped")}
                rec["trace"] = [{k: x.get(k) for k in ("attempt", "rc", "error_code", "mode",
                                                       "action", "applied", "seconds", "evidence")} for x in r["records"]]
            else:
                rec = baseline(arm, case, orc, f"{a.name}-{cid}-{arm}")
            rec.update(case=cid, family=case["family"], split=case["split"], arm=arm, rep=0,
                       name=a.name, runtime="k3d", max_tries=a.max_tries,
                       **ex.score(case, rec, orc))
            print(cid, arm, rec.get("ok"), rec.get("attempts"), rec.get("changed"),
                  rec.get("overshoot"), flush=True)
            with open(out / f"{a.name}.jsonl", "a") as f:
                f.write(json.dumps(rec, default=str) + "\n")


# the largest config a 3.5 GiB node still schedules, with the smallest Arrow batch
MAXCFG = {"executor.memory": "1g", OV: "1536m", MB: "16m"}


def baseline(arm: str, case: dict, orc: dict | None, tag: str) -> dict:
    steps = {"retry3": [({}, 3)],
             "double": [({}, 1), ({"executor.memory": "1g", OV: "768m"}, 1)],
             "maxcfg": [({}, 1), (MAXCFG, 1)]}.get(arm)
    if arm == "oracle":
        if not orc:
            return {"skipped": "no oracle"}
        best = min(((k, r) for k, v in orc["knobs"].items() for r in v["runs"]
                    if r["ok"] and v["min_ok"] == r["value"]), key=lambda kr: kr[1]["gb_h"],
                   default=None)
        if not best:
            return {"ok": False, "attempts": 0, "note": "no single-knob fix on the grid"}
        steps = [({best[0]: best[1]["value"]}, 1)]
    recs, cfg, ok = [], {}, False
    for change, n in steps:
        cfg = {**cfg, **change}
        for _ in range(n):
            r = run_raw(case, cfg, f"{tag}-{len(recs)}")
            recs.append(r)
            if r["ok"]:
                ok = True
                break
        if ok:
            break
    return {"ok": ok, "attempts": len(recs), "final_cfg": {**case["start"], **cfg} if ok else None,
            "seconds": round(sum(r["seconds"] for r in recs), 1),
            "core_h": sum(r["core_h"] for r in recs), "gb_h": sum(r["gb_h"] for r in recs)}


if __name__ == "__main__":
    main()
