"""Remediation rules: pick one lever for an error_code and move it one step.

The rules live in Postgres (remediation_rules), not in code. This module is
job-type neutral: the job type supplies current_value(path, cfg) to read a setting
out of its own config snapshot. The snapshot must carry `conf` and `env` dicts.
"""
from __future__ import annotations

from typing import Callable

import psycopg2.extras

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


def choose(error_code: str, retryable: bool | None, rules: list[dict], cfg: dict,
           mode: str | None, current_value: Callable) -> dict:
    """Pick one lever from the given rules and move it one step. No database access.

    Args:
        error_code: the classification the rules were looked up by.
        retryable: error_types.retryable, or None if the error_code is not registered.
        rules: remediation_rules rows for error_code, lowest priority first. Each has
            rule_id, condition, target_path, direction, steps and step_default.
        cfg: the failed run's config snapshot.
        mode: failure_mode, for rules whose condition is 'mode:<value>'.
        current_value: the job type's reader, (target_path, cfg) -> value or None.

    Returns:
        The chosen rule and the from/to values, or no_suggest_reason explaining why not.
    """
    if retryable is False:
        return {"no_suggest_reason":
                f"{error_code} cannot be fixed by configuration (retryable=false)"}
    if not rules:
        return {"no_suggest_reason": f"no remediation rule is registered for {error_code}"}

    for r in rules:
        if not condition_ok(r["condition"], cfg, mode, current_value):
            continue
        steps = [str(s) for s in r["steps"]]
        cur_val = current_value(r["target_path"], cfg)
        cur_val = str(cur_val) if cur_val is not None else r["step_default"]
        if cur_val in steps:
            i = steps.index(cur_val)
            if i + 1 >= len(steps):
                return {"no_suggest_reason":
                        f"{r['target_path']} has reached its ceiling of {cur_val}"}
            nxt = steps[i + 1]
        else:
            nxt = _beyond(steps, cur_val, r["direction"])
            if nxt is None:
                return {"no_suggest_reason":
                        f"{r['target_path']} current value {cur_val} is outside the configured steps"}
            cur_val = cur_val or "unset"
        return {"rule_id": r["rule_id"], "suggest_path": r["target_path"],
                "suggest_from": cur_val, "suggest_to": nxt, "direction": r["direction"]}
    # Unmet conditions mean the job never declared that knob: its code needs the fix.
    need = ", ".join(r["condition"] for r in rules if r["condition"]) or "(none)"
    return {"no_suggest_reason":
            f"{error_code} rule conditions unmet (needs: {need})"}


def load(conn, error_code: str) -> tuple[bool | None, list[dict]]:
    """Read an error_code's retryable flag and its rules, lowest priority first."""
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT retryable FROM error_types WHERE error_code = %s", (error_code,))
        row = cur.fetchone()
        cur.execute("""SELECT rule_id, condition, target_path, direction, steps, step_default
                       FROM remediation_rules WHERE error_code = %s ORDER BY priority""",
                    (error_code,))
        rules = [dict(r) for r in cur.fetchall()]
    return (row["retryable"] if row else None), rules


def suggest(conn, error_code: str, cfg: dict, mode: str | None,
            current_value: Callable) -> dict:
    """Look the rules up in Postgres and choose a lever. See choose()."""
    retryable, rules = load(conn, error_code)
    return choose(error_code, retryable, rules, cfg, mode, current_value)
