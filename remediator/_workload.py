"""Use batch size only where verified history supports a repeatable relationship."""

from __future__ import annotations

import json
import math


def validate(rows):
    if rows is not None and (type(rows) is not int or not 0 <= rows < 2**63):
        raise ValueError("input_rows must be a nonnegative 64-bit count or None")


def _family(features):
    # Failure mode is intentionally outside this key. A previously easy stage
    # can have a larger input today than a stage that used to fail frequently.
    c, n = features["cat"], features["num"]
    size = n.get("input_rows")
    if (type(size) is not int or not 0 < size < 2**63 or c.get("kind") != "adjust"
            or c.get("rule_answer") != "yes"
            # declared safe to run twice, or this failure was verified to have written
            # nothing (a verified job must be declared rerun_safe: "no")
            or (c.get("rerun_safe") != "yes" and not n.get("verified_retry"))
            or c.get("job_kind") != "batch" or c.get("in_incident") != "no"
            or c.get("target_path") in (None, "none")):
        return None
    before, after = n.get("from_mib"), n.get("to_mib")
    if not all(type(v) in (int, float) and 0 < v < math.inf for v in (before, after)):
        return None
    if before >= after:
        return None
    return json.dumps([c["env"], c["job_type"], c["error_code"], c["target_path"],
                       before, after, n["attempt"], features["signals"]])


def fit(rows, minimum, share):
    """Keep only disjoint size ranges confirmed in a later time block.

    Each side needs multiple jobs. The later block may invalidate a range,
    but never widens it. Missing measurements leave the ordinary model intact.
    """
    groups = {}
    for row in rows:
        key = _family(row["features"])
        if key:
            groups.setdefault(key, []).append(row)
    profiles = {}
    for key, group in groups.items():
        group.sort(key=lambda r: (r["decided_at"], r["decision_id"]))
        split = len(group) - max(1, round(len(group) * share))
        cutoff = group[split]["decided_at"]
        early = [r for r in group[:split] if r["decided_at"] < cutoff
                 and r.get("observed_at") is not None and r["observed_at"] < cutoff]
        bands = []
        for label in (1, 0):
            side = [r for r in early if r["label"] == label]
            sizes = {r["features"]["num"]["input_rows"] for r in side}
            if (len(side) < minimum or len(sizes) < 2
                    or len({r["job_id"] for r in side}) < 2):
                break
            bands.append(dict(low=min(sizes), high=max(sizes), outcomes=len(side),
                              succeeded=len(side) if label else 0))
        if len(bands) != 2 or bands[0]["high"] >= bands[1]["low"]:
            continue
        # Even late or tied observations cannot contradict the learned order.
        max_success = max(r["features"]["num"]["input_rows"] for r in group if r["label"])
        min_failure = min(r["features"]["num"]["input_rows"] for r in group if not r["label"])
        if max_success >= min_failure:
            continue
        later = group[split:]
        if not all(sum(r["label"] == label and
                       band["low"] <= r["features"]["num"]["input_rows"] <= band["high"]
                       for r in later) >= minimum for label, band in zip((1, 0), bands)):
            continue
        profiles[key] = {"bands": bands, "modes": sorted({
            r["features"]["cat"]["failure_mode"] for r in early})}
    return profiles


def place(base, features):
    """Where this batch size lies against the verified ranges of its family, or None.

    ("inside", band): in a verified range. ("above", failure band): larger than the
    smallest size that failed in this setting, so it cannot fit where that one did not.
    ("gap", None): between the largest verified success and the smallest verified
    failure: nothing was observed there, and no capacity is guessed. A size below the
    smallest verified success, an unknown stage or a family without a profile is None
    and keeps the ordinary model.
    """
    profile = base.get("workload", {}).get(_family(features))
    if not profile or features["cat"]["failure_mode"] not in profile["modes"]:
        return None
    size = features["num"]["input_rows"]
    good, bad = profile["bands"]
    for band in (good, bad):
        if band["low"] <= size <= band["high"]:
            return "inside", band
    if good["high"] < size < bad["low"]:
        return "gap", None
    if size > bad["high"]:
        return "above", bad
    return None


def match(base, features):
    """The band that decides a score, or None to use the ordinary model.

    Inside a verified range the band's own rate is the score. Outside (a gap between
    the ranges, or above them) the band can only lower the ordinary score, never raise
    it: a gap has no outcome of its own, so it counts as no evidence, and a size above a
    failure cannot fit where the smaller one did not. The caller takes the smaller.
    """
    found = place(base, features)
    if not found:
        return None
    where, band = found
    return {"succeeded": 0, "outcomes": 0, "cap_only": True} if where == "gap" else (
        {**band, "cap_only": True} if where == "above" else band)


def size_plan(base, features):
    """What to do with a held batch whose size was not verified, or None.

    Returns the largest size verified to succeed in this setting and the chunks of at
    most that many rows the batch would need, so an operator can approve a separate
    partitioned recovery (docs/partitioned.md). `scaled_mib` is the memory the same
    setting would need if memory grew in proportion to rows; it is a hint for a person
    and nothing here applies it.
    """
    found = place(base, features)
    if not found or found[0] == "inside":
        return None
    profile = base["workload"][_family(features)]
    proven = profile["bands"][0]["high"]
    size, to_mib = features["num"]["input_rows"], features["num"]["to_mib"]
    return {"where": found[0], "input_rows": size, "verified_rows": proven,
            "chunks": -(-size // proven),
            "scaled_mib": int(-(-size * to_mib // proven // 256) * 256)}
