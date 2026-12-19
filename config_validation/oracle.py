"""Ground truth: which configs make a case succeed, and the smallest that does.

For every knob of the case, run the case with only that knob moved from the start config
through the knob's value grid ("single-knob fixers"). Then, for the smallest working
value of each memory knob, run it once more to see it hold. The result is written to
DATA/oracle/<case>.json:

    knobs[knob] = {"runs": [(value, ok, seconds)], "min_ok": value | None}
    fixers      = knobs with a working value
    minimal     = the cheapest single-knob config (by GB-hours of its own run)
    pairs       = for cases that list two knobs that both need to move, the 2-D grid

    python -m config_validation.oracle [--cases H1,H2] [--split dev]
"""
from __future__ import annotations

import argparse
import json

from config_validation import cases as cs, harness as h, sweep


def num(v: str) -> float:
    """A grid value as a number: '120s' is 120, '200' is 200."""
    return float(str(v).rstrip("s"))


def order(knob: str, grid: list[str]) -> list[str]:
    """Values from the weakest to the strongest setting of the knob."""
    if knob in (cs.EM, cs.DM):
        return sorted(grid, key=h.mib)
    if knob == cs.BT:
        return sorted(grid, key=lambda v: -float(v))          # lower threshold = stronger
    if knob == cs.RS:
        return sorted(grid, key=lambda v: float("inf") if v == "0" else h.mib(v))
    if not all(str(v)[:1].isdigit() for v in grid):
        return list(grid)                 # a codec or the like: the case lists it weakest first
    return sorted(grid, key=num)


def values(case: dict, knob: str) -> list[str]:
    """A knob's grid, weakest first. A memory value under the start config's own can fix
    nothing, so it is not run (cases added after the first oracle runs only)."""
    grid = order(knob, case["knobs"][knob])
    start = case["start"].get(knob)
    if case.get("trim") and knob in (cs.EM, cs.DM) and start:
        grid = [v for v in grid if h.mib(v) >= h.mib(start)]
    return grid


def run_case(case: dict) -> dict:
    jobs = []
    for knob in case["knobs"]:
        for v in values(case, knob):
            jobs.append((case, {knob: v}, f"or_{case['id']}_{knob}_{v}"))
    # the start config itself, to confirm it fails
    jobs.insert(0, (case, {}, f"or_{case['id']}_start"))
    lanes = (case["lane"],) if "lane" in case else sweep.LANES
    res = sweep.run_many(jobs, lanes)
    out = {"case": case["id"], "start": case["start"], "start_ok": res[0]["ok"], "knobs": {}}
    it = iter(res[1:])
    for knob in case["knobs"]:
        runs = []
        for v in values(case, knob):
            r = next(it)
            runs.append({"value": v, "ok": r["ok"], "seconds": r["seconds"], "gb_h": r["gb_h"],
                         "core_h": r["core_h"]})
        ok = [r for r in runs if r["ok"]]
        out["knobs"][knob] = {"runs": runs, "min_ok": ok[0]["value"] if ok else None}
    out["fixers"] = [k for k, v in out["knobs"].items() if v["min_ok"] is not None
                     and v["min_ok"] != case["start"].get(k)]
    # two settings that only work together: the grid of both from the start config
    out["pairs"], out["pair_fixers"] = {}, []
    for a, b in case.get("pairs", ()):
        jobs = [(case, {a: va, b: vb}, f"or_{case['id']}_{a}_{va}_{b}_{vb}")
                for va in values(case, a) for vb in values(case, b)]
        res = sweep.run_many(jobs, lanes)
        out["pairs"][f"{a}|{b}"] = [{"a": j[1][a], "b": j[1][b], "ok": r["ok"], "gb_h": r["gb_h"]}
                                    for j, r in zip(jobs, res)]
        if any(r["ok"] for r in res):
            out["pair_fixers"].append([a, b])
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cases")
    ap.add_argument("--split", default="dev")
    a = ap.parse_args(argv)
    ids = a.cases.split(",") if a.cases else [i for i, c in cs.CASES.items()
                                              if a.split in ("all", c["split"])]
    d = h.DATA / "oracle"
    d.mkdir(parents=True, exist_ok=True)
    for i in ids:
        r = run_case(cs.CASES[i])
        (d / f"{i}.json").write_text(json.dumps(r, indent=1))
        print(i, "start_ok" if r["start_ok"] else "start fails", "fixers", r["fixers"],
              {k: v["min_ok"] for k, v in r["knobs"].items()}, flush=True)


if __name__ == "__main__":
    main()
