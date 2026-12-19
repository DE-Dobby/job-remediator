"""Summarise results/*.jsonl: per workload family and arm.

    python -m config_validation.report --names dev-v0 [--split dev|heldout|all] [--md]
"""
from __future__ import annotations

import argparse
import collections
import json
import statistics

from config_validation import harness as h

FAMILY = {"H": "heap (few huge groups)", "P": "too few shuffle partitions",
          "S": "hot-key skew", "B": "broadcast too big", "C": "driver collect", "D": "driver heap (hinted broadcast)",
          "U": "python UDF holds memory (k3d)", "W": "python UDF big batch (k3d)",
          "R": "result size limit (large driver)", "N": "small driver (512m)",
          "E": "executor lost (paused)", "K": "S3 connection pool", "G": "local disk full",
          "L": "executors OOMKilled in a loop (k3d)"}
ARMS = ["ours", "retry3", "double", "maxcfg", "oracle"]


def load(names: list[str]) -> list[dict]:
    """The records, scored again against the oracle on disk (the scoring may have improved
    since a run was recorded)."""
    from config_validation import cases as cs, experiment as ex, k8s
    out = []
    for n in names:
        p = h.DATA / "results" / f"{n}.jsonl"
        if p.exists():
            for line in open(p):
                r = json.loads(line)
                case = cs.CASES.get(r["case"]) or k8s.CASES.get(r["case"])
                for k in ("changed", "all_right", "some_right", "overshoot"):
                    r.pop(k, None)
                r.update(ex.score(case, r, ex.oracle_of(r["case"])))
                out.append(r)
    # a later record of the same (case, arm) in a "-oracle"/"-rerun" file replaces earlier ones
    last = {(r["case"], r["arm"]): r["name"] for r in out if r["name"].endswith(("-oracle", "-rerun"))}
    return [r for r in out if last.get((r["case"], r["arm"]), r["name"]) == r["name"]]


def table(rows: list[dict], split: str) -> str:
    rows = [r for r in rows if split == "all" or r["split"] == split]
    out = ["| family | arm | n | success | attempts | right knob | overshoot (median) | core-h | GB-h | wall s |",
           "|---|---|---|---|---|---|---|---|---|---|"]
    for fam in sorted({r["family"] for r in rows}):
        for arm in ARMS:
            rs = [r for r in rows if r["family"] == fam and r["arm"] == arm]
            if not rs:
                continue
            ok = [r for r in rs if r.get("ok")]
            ov = [v for r in ok for v in (r.get("overshoot") or {}).values()]
            right = [r for r in ok if r.get("changed")]
            f = lambda xs: f"{statistics.mean(xs):.4f}" if xs else "-"
            out.append("| {} {} | {} | {} | {}/{} | {} | {} | {} | {} | {} | {} |".format(
                fam, FAMILY.get(fam, ""), arm, len(rs), len(ok), len(rs),
                f"{statistics.mean(r['attempts'] for r in rs):.1f}",
                f"{sum(r.get('all_right', False) for r in right)}/{len(right)}" if right else "-",
                f"{statistics.median(ov):.2f}" if ov else "-",
                f([r["core_h"] for r in rs if "core_h" in r]),
                f([r["gb_h"] for r in rs if "gb_h" in r]),
                f"{statistics.mean(r['seconds'] for r in rs if 'seconds' in r):.0f}"))
    return "\n".join(out)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--names", required=True)
    ap.add_argument("--split", default="all")
    a = ap.parse_args(argv)
    rows = load(a.names.split(","))
    print(table(rows, a.split))
    print()
    for r in rows:
        if r["arm"] == "ours":
            print(r["name"], r["case"], "ok" if r.get("ok") else "FAIL", r["attempts"],
                  [(t.get("error_code"), t.get("action"), t.get("applied")) for t in r.get("trace", [])],
                  r.get("stopped") or "")


if __name__ == "__main__":
    main()
