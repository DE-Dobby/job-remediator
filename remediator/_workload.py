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
            or c.get("rule_answer") != "yes" or c.get("rerun_safe") != "yes"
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


def match(base, features):
    """An unknown stage or a count in the gap must not inherit a guessed capacity."""
    profile = base.get("workload", {}).get(_family(features))
    if profile and features["cat"]["failure_mode"] in profile["modes"]:
        for band in profile["bands"]:
            if band["low"] <= features["num"]["input_rows"] <= band["high"]:
                return band
    return None
