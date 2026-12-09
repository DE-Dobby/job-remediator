"""Remediation rules: what to do about an error_code.

A rule has an action kind:

    adjust       move one lever one step, then re-run
    retry        re-run as-is
    retry_after  re-run as-is after the rule's delay_s seconds, plus up to its jitter_s
    escalate     do not re-run; the failure waits for a human

The rules live in Postgres (remediation_rules), not in code. This module is
job-type neutral: the job type supplies current_value(path, cfg) to read a setting
out of its own config snapshot. The snapshot must carry `conf` and `env` dicts.
"""
from __future__ import annotations

from typing import Callable

import psycopg2.extras

ADJUST, RETRY, RETRY_AFTER, ESCALATE = "adjust", "retry", "retry_after", "escalate"
AS_IS = (RETRY, RETRY_AFTER)        # re-runs that change nothing

_UNIT = {"k": 2**10, "m": 2**20, "g": 2**30, "t": 2**40, "s": 1, "ms": 0.001}


def _num(v) -> float | None:
    """Parse a Spark config value into a number, or None if it is not comparable.

    Handles '512m', '120s', '200' and '-1'.
    """
    if v is None:
        return None
    t = str(v).strip().lower()
    try:
        return float(t)
    except ValueError:
        pass
    for suffix, mult in sorted(_UNIT.items(), key=lambda kv: -len(kv[0])):
        if t.endswith(suffix):
            try:
                return float(t[: -len(suffix)]) * mult
            except ValueError:
                return None
    return None


def _beyond(steps: list[str], cur, direction: str) -> str | None:
    """Pick the first step past the current value, in the rule's direction.

    Used when the current value is not one of the configured steps. Falls back to the
    first step when the values cannot be compared.
    """
    c = _num(cur)
    if c is None:
        return steps[0]
    for st in steps:
        n = _num(st)
        if n is None:
            continue
        if (direction == "up" and n > c) or (direction == "down" and n < c):
            return st
    return None


def condition_ok(cond: str | None, cfg: dict, mode: str | None,
                 current_value: Callable) -> bool:
    """Evaluate a rule condition. Only four forms are supported.

    conf_set:<key> / env_set:<key> / unset:<path> / mode:<failure_mode>

    conf_set and env_set check whether the submitted spec declares that knob.
    Any other form is treated as not matching.
    """
    if not cond:
        return True
    kind, _, val = cond.partition(":")
    if kind == "conf_set":
        return val in cfg["conf"]
    if kind == "env_set":
        return val in cfg["env"]
    if kind == "unset":
        return current_value(val, cfg) is None
    if kind == "mode":
        return mode == val
    return False        # an unrecognised form never matches


def _escalate(reason: str, rule_id: int | None = None) -> dict:
    """Build the suggestion that hands the failure to a human."""
    out = {"action": ESCALATE, "no_suggest_reason": reason}
    if rule_id is not None:
        out["rule_id"] = rule_id
    return out


def choose(error_code: str, retryable: bool | None, rules: list[dict], cfg: dict,
           mode: str | None, current_value: Callable,
           default_value: Callable | None = None) -> dict:
    """Pick the first rule whose condition holds and say what it asks for. No database
    access.

    Args:
        error_code: the classification the rules were looked up by.
        retryable: error_types.retryable, or None if the error_code is not registered.
        rules: remediation_rules rows for error_code, lowest priority first. Each has
            rule_id, condition and action; an adjust rule also target_path, direction,
            steps and step_default; retry_after also delay_s. A row without an action
            is an adjust rule. `allowed_delays` is not read here: it only makes
            candidates for scoring (candidates.py), never the rule's answer.
        cfg: the failed run's config snapshot.
        mode: failure_mode, for rules whose condition is 'mode:<value>'.
        current_value: the job type's reader, (target_path, cfg) -> value or None.
        default_value: the job type's (target_path, cfg) -> the value in effect when the
            job set none, or None if it does not know. Asked before the rule's
            step_default, so a step is taken from what the job really ran with.

    Returns:
        Always `action`. For adjust: the rule and the from/to values. For retry and
        retry_after: the rule, its max_retries, delay_s and, if set, jitter_s. For escalate:
        no_suggest_reason, also when an adjust rule cannot move (ceiling, unmet
        condition) or nothing is registered.
    """
    for r in rules:
        if not condition_ok(r["condition"], cfg, mode, current_value):
            continue
        action = r.get("action") or ADJUST
        if action == ESCALATE:
            return _escalate(f"{error_code} is not re-run: no setting or retry fixes it, "
                             f"it needs a human (escalate)", r["rule_id"])
        if retryable is False:
            break
        if action in AS_IS:
            out = {"action": action, "rule_id": r["rule_id"],
                   "max_retries": r.get("max_retries")}
            if action == RETRY_AFTER:
                out["delay_s"] = int(r["delay_s"])
                if r.get("jitter_s"):
                    out["jitter_s"] = int(r["jitter_s"])
            return out
        steps = [str(s) for s in r["steps"]]
        cur_val = current_value(r["target_path"], cfg)
        if cur_val is None and default_value is not None:
            cur_val = default_value(r["target_path"], cfg)
        cur_val = str(cur_val) if cur_val is not None else r["step_default"]
        if cur_val in steps:
            i = steps.index(cur_val)
            if i + 1 >= len(steps):
                return _escalate(f"{r['target_path']} has reached its ceiling of {cur_val}",
                                 r["rule_id"])
            nxt = steps[i + 1]
        else:
            nxt = _beyond(steps, cur_val, r["direction"])
            if nxt is None:
                return _escalate(f"{r['target_path']} current value {cur_val} is outside "
                                 f"the configured steps", r["rule_id"])
            cur_val = cur_val or "unset"
        return {"action": ADJUST, "rule_id": r["rule_id"], "suggest_path": r["target_path"],
                "suggest_from": cur_val, "suggest_to": nxt, "direction": r["direction"]}
    if retryable is False:
        return _escalate(f"{error_code} cannot be fixed by configuration or a re-run "
                         f"(retryable=false)")
    if not rules:
        return _escalate(f"no remediation rule is registered for {error_code}")
    # Unmet conditions mean the job never declared that knob: its code needs the fix.
    need = ", ".join(r["condition"] for r in rules if r["condition"]) or "(none)"
    return _escalate(f"{error_code} rule conditions unmet (needs: {need})")


def load(conn, error_code: str) -> tuple[bool | None, list[dict]]:
    """Read an error_code's retryable flag and its rules, lowest priority first."""
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT retryable FROM error_types WHERE error_code = %s", (error_code,))
        row = cur.fetchone()
        cur.execute("""SELECT rule_id, condition, action, target_path, direction, steps,
                              step_default, delay_s, max_retries, allowed_delays, jitter_s
                       FROM remediation_rules WHERE error_code = %s ORDER BY priority""",
                    (error_code,))
        rules = [dict(r) for r in cur.fetchall()]
    return (row["retryable"] if row else None), rules


def suggest(conn, error_code: str, cfg: dict, mode: str | None,
            current_value: Callable, default_value: Callable | None = None) -> dict:
    """Look the rules up in Postgres and choose what to do. See choose()."""
    retryable, rules = load(conn, error_code)
    return choose(error_code, retryable, rules, cfg, mode, current_value, default_value)


def jittered_delay(delay_s: int, jitter_s: int | None, seed: str) -> int:
    """Return delay_s plus 0..jitter_s seconds, fixed by `seed`.

    The spread keeps jobs that failed together from all coming back at the same second.
    It is derived from the failure's identity, not drawn: judging the same failure again
    gives the same delay.
    """
    if not jitter_s or jitter_s <= 0:
        return int(delay_s)
    import hashlib
    return int(delay_s) + int(hashlib.sha256(seed.encode()).hexdigest(), 16) % (int(jitter_s) + 1)
