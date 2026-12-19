"""The remediator loop and its baselines on the cases, scored against the oracle.

    python -m config_validation.experiment --name dev-v0 --cases H1,H2 [--arms ours,retry3,...]
        [--rules path.json] [--max-tries 3] [--lane 2] [--repeat 1]

Arms (every arm pays for its failed attempts):
    ours      the remediator loop from the start config (spark-submit wrapper, task-log
              collector, History Server evidence, core.judge, the rules)
    retry3    the start config, three attempts, nothing changed
    double    one failed start attempt, then every memory knob (executor, driver) doubled once
    maxcfg    one failed start attempt, then the largest config the laptop allows
    oracle    one run at the oracle's cheapest working config (a bound, not a policy)

Results: DATA/results/<name>.jsonl, one JSON object per (case, arm, repeat).
"""
from __future__ import annotations

import argparse
import json
import time

from config_validation import cases as cs, cluster, harness as h

MAXCFG = {cs.EM: "5g", cs.DM: "6g", cs.SP: "800", cs.RS: "0"}
# what "the largest config" means for a knob only some cases have (used where the case lists it)
MAXCFG_EXTRA = {cs.NT: "600s", cs.CM: "500", cs.CA: "60s"}
KNOB_OF = {  # rule target_path -> case knob key
    "executor.memory": cs.EM, "driver.memory": cs.DM, "conf.spark.sql.shuffle.partitions": cs.SP,
    "conf.spark.sql.autoBroadcastJoinThreshold": cs.BT, "conf.spark.driver.maxResultSize": cs.RS,
    "executor.memoryOverhead": "executor.memoryOverhead",
    "conf.spark.executor.pyspark.memory": "conf.spark.executor.pyspark.memory",
    "conf.spark.sql.execution.arrow.maxBytesPerBatch":
        "conf.spark.sql.execution.arrow.maxBytesPerBatch"}
MEMORY_KNOBS = (cs.EM, cs.DM, "executor.memoryOverhead", "conf.spark.executor.pyspark.memory")


def oracle_of(case_id: str) -> dict | None:
    p = h.DATA / "oracle" / f"{case_id}.json"
    return json.loads(p.read_text()) if p.exists() else None


def score(case: dict, rec: dict, orc: dict | None) -> dict:
    """Right-knob and overshoot of a final config against the oracle."""
    if not rec.get("ok") or orc is None:
        return {}
    fin = rec.get("final_cfg") or {}
    changed = {k: v for k, v in fin.items() if v != case["start"].get(k)}
    changed = {k: v for k, v in changed.items() if k in orc["knobs"] or k in KNOB_OF.values()}
    fixers = set(orc["fixers"]) | {k for pr in orc.get("pair_fixers", []) for k in pr}
    right = [k for k in changed if k in fixers]
    over = {}
    for k in changed:
        mo = orc["knobs"].get(k, {}).get("min_ok")
        if mo and k in MEMORY_KNOBS:
            over[k] = round(h.mib(changed[k]) / h.mib(mo), 2)
    return {"changed": changed, "all_right": bool(changed) and len(right) == len(changed),
            "some_right": bool(right), "overshoot": over}


def _sum(recs: list[dict]) -> dict:
    return {"seconds": round(sum(r["seconds"] for r in recs), 1),
            "core_h": sum(r["core_h"] for r in recs), "gb_h": sum(r["gb_h"] for r in recs)}


def run_baseline(arm: str, case: dict, master: str, tag: str, orc: dict | None) -> dict:
    steps: list[tuple[dict, int]] = []
    if arm == "retry3":
        steps = [({}, 3)]
    elif arm == "double":
        dbl = {k: f"{int(h.mib(case['start'][k]) * 2)}m" for k in MEMORY_KNOBS if k in case["start"]}
        steps = [({}, 1), (dbl, 1)]
    elif arm == "maxcfg":
        steps = [({}, 1), ({**MAXCFG, **{k: v for k, v in MAXCFG_EXTRA.items()
                                         if k in case["knobs"]}}, 1)]
    elif arm == "oracle":
        if not orc:
            return {"skipped": "no oracle"}
        best = min((r for k, v in orc["knobs"].items() for r in v["runs"]
                    if r["ok"] and v["min_ok"] == r["value"]), key=lambda r: r["gb_h"], default=None)
        pair = min(((k, r) for k, v in orc.get("pairs", {}).items() for r in v if r["ok"]),
                   key=lambda kr: kr[1]["gb_h"], default=None)
        if best:
            knob = next(k for k, v in orc["knobs"].items() if v["min_ok"] == best["value"])
            steps = [({knob: best["value"]}, 1)]
        elif pair:
            ka, kb = pair[0].split("|")
            steps = [({ka: pair[1]["a"], kb: pair[1]["b"]}, 1)]
        else:
            return {"ok": False, "attempts": 0, "note": "no fix on the single or pair grid"}
    recs, cfg, ok = [], {}, False
    for change, n in steps:
        cfg = {**cfg, **change}
        for _ in range(n):
            r = h.run_raw(case, cfg, f"{tag}_{len(recs)}", master)
            recs.append(r)
            if r["ok"]:
                ok = True
                break
        if ok:
            break
    out = {"ok": ok, "attempts": len(recs), "final_cfg": {**case["start"], **cfg} if ok else None,
           **_sum(recs)}
    return out


def run_case(case: dict, arms: list[str], lane: int, name: str, rules, max_tries: int,
             rep: int) -> list[dict]:
    master = cluster.url(case.get("lane", lane))        # some cases need a lane of their own
    orc = oracle_of(case["id"])
    out = []
    for arm in arms:
        tag = f"{name}_{case['id']}_{arm}_{rep}"
        t0 = time.time()
        if arm == "ours":
            r = h.run_loop(case, master, tag, rules_file=rules, max_tries=max_tries)
            rec = {k: r[k] for k in ("ok", "attempts", "final_cfg", "seconds", "core_h", "gb_h",
                                     "stopped")}
            rec["trace"] = [{k: a.get(k) for k in ("attempt", "rc", "error_code", "mode",
                                                   "action", "applied", "seconds")} for a in r["records"]]
        else:
            rec = run_baseline(arm, case, master, tag, orc)
        rec.update(case=case["id"], family=case["family"], split=case["split"], arm=arm,
                   rep=rep, name=name, runtime="spark-standalone", max_tries=max_tries,
                   **score(case, rec, orc))
        out.append(rec)
        print(case["id"], arm, "ok" if rec.get("ok") else "FAIL", rec.get("attempts"),
              rec.get("changed"), rec.get("overshoot"), f"{time.time() - t0:.0f}s", flush=True)
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--cases", required=True)
    ap.add_argument("--arms", default="ours,retry3,double,maxcfg,oracle")
    ap.add_argument("--rules")
    ap.add_argument("--max-tries", type=int, default=3)
    ap.add_argument("--lane", type=int, default=2)
    ap.add_argument("--repeat", type=int, default=1)
    a = ap.parse_args(argv)
    d = h.DATA / "results"
    d.mkdir(parents=True, exist_ok=True)
    with open(d / f"{a.name}.jsonl", "a") as f:
        for rep in range(a.repeat):
            for cid in a.cases.split(","):
                for rec in run_case(cs.CASES[cid], a.arms.split(","), a.lane, a.name,
                                    a.rules, a.max_tries, rep):
                    f.write(json.dumps(rec, default=str) + "\n")
                    f.flush()


if __name__ == "__main__":
    main()
