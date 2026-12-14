"""Candidates: the concrete actions a failure could be answered with.

A candidate is produced by code from the rules, never by a model (docs/ontology.md,
6.3). The first version makes at most two:

    1  the rule's answer, exactly what rules.choose() returned
    2  for an as-is re-run, one delay the rule lists in allowed_delays

`escalate` is not a candidate: it is the decision when nothing else is chosen. An error
type that is not retryable, or whose rule escalates, has no candidates at all; that is
not a model's to override.

generate() only builds the list. Whether each one may run (attempt and as-is caps,
capacity, re-run safety) is checked by the caller, which has the run's state.
"""
from __future__ import annotations

from remediator import rules

MAX_CANDIDATES = 5
MAX_DELAY_ALTERNATIVES = 1


def key(c: dict) -> str:
    """Return the normalised identity of a candidate: kind|target_path|to|delay_s."""
    return "|".join(str(c.get(f) if c.get(f) is not None else "")
                    for f in ("kind", "target_path", "to_value", "delay_s"))


def delay_band(delay_s) -> str:
    """Name the range a re-run's wait falls in. A jittered delay differs by seconds from
    one failure to the next; the band is what makes two of them the same choice."""
    if not delay_s:
        return "none"
    for limit, name in ((60, "under_60s"), (180, "60s_to_180s"), (360, "180s_to_360s"),
                        (900, "360s_to_900s")):
        if delay_s < limit:
            return name
    return "over_900s"


def ladder(c: dict) -> dict | None:
    """Return where an adjustment stands on its rule's steps: the step it moves to
    (1 = the first), how many there are and how many are left after it. None for a
    candidate that is not an adjustment or whose value is not one of the steps.

    A rule with a relative step (step_by) has no list: its steps are walked from the
    job's original value (the candidate's original_value, else its from_value) until
    the rule's caps end them."""
    if c.get("kind") != rules.ADJUST:
        return None
    snapshot = c.get("rule_snapshot") or {}
    if snapshot.get("step_by"):
        origin = c.get("original_value") or c.get("from_value")
        steps, value = [], origin
        while value is not None and len(steps) < 64:
            value, _ = rules.step_up(snapshot["step_by"], value, origin)
            if value is not None:
                steps.append(value)
    else:
        steps = [str(s) for s in snapshot.get("steps") or []]
    if str(c.get("to_value")) not in steps:
        return None
    i = steps.index(str(c["to_value"]))
    return {"step": i + 1, "steps": len(steps), "steps_left_after": len(steps) - i - 1}


def generate(sug: dict, rule: dict | None, retryable: bool | None) -> list[dict]:
    """Build a failure's candidates: the rule's answer first, then its allowed delay.

    Args:
        sug: rules.choose() output for the failure.
        rule: the remediation_rules row sug came from, or None.
        retryable: error_types.retryable.

    Returns:
        Candidates in order, without duplicates, at most MAX_CANDIDATES. Each has kind,
        target_path, from_value, to_value, delay_s, rule_id, rule_snapshot (the rule as
        it is now), candidate_key and position (1 = the rule's answer); an adjustment
        also original_value, the setting's value before any override.
    """
    if sug.get("action") in (None, rules.ESCALATE) or retryable is False or rule is None:
        return []
    base = {"rule_id": rule.get("rule_id"), "rule_snapshot": dict(rule)}
    out = [{**base, "kind": sug["action"], "target_path": sug.get("suggest_path"),
            "from_value": sug.get("suggest_from"), "to_value": sug.get("suggest_to"),
            "delay_s": sug.get("delay_s")}]
    if sug["action"] == rules.ADJUST:
        out[0]["original_value"] = sug.get("original")
    if sug["action"] in rules.AS_IS:
        for d in rule.get("allowed_delays") or []:
            if isinstance(d, int) and not isinstance(d, bool) and d > 0:
                out.append({**base, "kind": rules.RETRY_AFTER, "target_path": None,
                            "from_value": None, "to_value": None, "delay_s": d})
    seen, unique, alternatives = set(), [], 0
    for c in out:
        k = key(c)
        if k in seen:
            continue
        if unique:
            if alternatives >= MAX_DELAY_ALTERNATIVES:
                continue
            alternatives += 1
        seen.add(k)
        unique.append({**c, "candidate_key": k})
    unique = unique[:MAX_CANDIDATES]
    for i, c in enumerate(unique, 1):
        c["position"] = i
    return unique
