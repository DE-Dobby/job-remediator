"""Remediation rules: what to do about an error_code.

A rule has an action kind:

    adjust       move one lever one step, then re-run. The step is either the next of
                 the rule's fixed `steps`, or relative to the current value (`step_by`)
    retry        re-run as-is
    retry_after  re-run as-is after the rule's delay_s seconds, plus up to its jitter_s
    escalate     do not re-run; the failure waits for a human

The rules live in Postgres (remediation_rules), not in code. This module is
job-type neutral: the job type supplies current_value(path, cfg) to read a setting
out of its own config snapshot. The snapshot must carry `conf` and `env` dicts.
"""
from __future__ import annotations

import math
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


# ---------------------------------------------------------------- relative steps

_MEM = ("k", "m", "g", "t")
_MIB = 2**20


def _is_mem(v) -> bool:
    """True for a value written as a memory size: '512m', '8g'."""
    t = str(v).strip().lower() if v is not None else ""
    return t[-1:] in _MEM and _num(t) is not None


class _Scale:
    """How one rule's values are read and written: memory sizes, seconds or plain counts.

    A rule that names a memory size anywhere (ceiling, round, at_least) is about memory,
    and so is a current value written as one. There a bare number is MiB, as Spark reads
    its memory settings, and a value is written in whole MiB: '1536m', or '2g' when it is
    whole GiB. Seconds keep their 's'. Anything else is a whole number.
    """

    def __init__(self, spec: dict, cur):
        self.mem = _is_mem(cur) or any(_is_mem(spec.get(k))
                                       for k in ("ceiling", "round", "at_least"))
        self.seconds = not self.mem and str(cur).strip().lower().endswith("s")
        unit = self.parse(spec.get("round"))
        self.unit = unit if unit and unit > 0 else (_MIB if self.mem else 1)

    def parse(self, v) -> float | None:
        n = _num(v)
        if n is None or not self.mem or _is_mem(v):
            return n
        return n * _MIB

    def fmt(self, n: float) -> str:
        if self.mem:
            mib = int(n // _MIB)
            return f"{mib // 1024}g" if mib % 1024 == 0 else f"{mib}m"
        return f"{int(n)}s" if self.seconds else str(int(n))

    def _unit(self, n: float) -> float:
        """The rounding unit for a value: the rule's, and whole GiB for memory from 8g up."""
        return max(self.unit, 2**30) if self.mem and n >= 8 * 2**30 else self.unit

    def up(self, n: float) -> float:
        return math.ceil(n / self._unit(n) - 1e-9) * self._unit(n)

    def down(self, n: float) -> float:
        return math.floor(n / self._unit(n) + 1e-9) * self._unit(n)


def _move(spec: dict, scale: _Scale) -> tuple[float | None, float | None]:
    """Return a step_by's (factor, add); exactly one is set when the spec is usable.
    `add` is read like a value of the rule: '512m', or a bare number (MiB for memory)."""
    try:
        factor = float(spec["factor"]) if spec.get("factor") is not None else None
    except (TypeError, ValueError):
        return None, None
    add = scale.parse(spec.get("add"))
    if factor is not None and factor > 1 and spec.get("add") is None:
        return factor, None
    if add is not None and add > 0 and factor is None:
        return None, add
    return None, None


def step_up(spec: dict, cur, original=None) -> tuple[str | None, str | None]:
    """Take one relative step up from the current value.

    Args:
        spec: the rule's step_by:
            factor      multiply the current value by this (> 1), or
            add         add this much (> 0); exactly one of the two
            round       round the result up to a multiple of this ('256m'); default
                        whole MiB for memory, whole numbers otherwise. Memory of 8g and
                        more is rounded to whole GiB
            at_least    a step never lands below this: a value far under it goes there
                        in one step
            max_factor  never past this many times the job's original value (at_least,
                        if the original was below it)
            ceiling     never past this value
        cur: the value the failed run had.
        original: the value the job had before anything was changed; `cur` when not
            known.

    Returns:
        (the next value, None), or (None, why there is none).
    """
    scale = _Scale(spec, cur)
    factor, add = _move(spec, scale)
    c = scale.parse(cur)
    if factor is None and add is None:
        return None, ("cannot be stepped: the rule's step_by needs a factor above 1 or an "
                      "add above 0")
    if c is None:
        return None, f"current value {cur} cannot be read as a number"
    nxt = c * factor if factor is not None else c + add
    base = scale.parse(original)
    base = c if base is None else base
    floor = scale.parse(spec.get("at_least"))
    started = f"its original {original if original is not None else cur}"
    if floor is not None:
        nxt = max(nxt, floor)
        if base < floor:
            base, started = floor, f"the rule's at_least {spec['at_least']}"
    nxt = scale.up(nxt)
    limits = []
    try:
        if spec.get("max_factor") is not None:
            limits.append((base * float(spec["max_factor"]),
                           f"{float(spec['max_factor']):g} times {started}"))
    except (TypeError, ValueError):
        pass
    top = scale.parse(spec.get("ceiling"))
    if top is not None:
        limits.append((top, "the rule's ceiling"))
    limit = min(limits, default=None, key=lambda x: x[0])
    if limit and nxt > limit[0]:
        nxt = limit[0]
    if nxt <= c:
        return None, f"has reached its ceiling of {cur} ({limit[1] if limit else 'no step left'})"
    return scale.fmt(nxt), None


def step_back(rule: dict, value, original) -> str | None:
    """Take one step from a kept value back toward the job's original value.

    A step_by rule undoes one step (divide by the factor, or subtract the add, rounded
    down); a rule with fixed steps goes to the nearest step between the two. A step that
    would pass the original, or land under the rule's at_least, gives the original
    itself: there is nothing in between that the rule would have set.

    Returns:
        The lower value (for a 'down' rule: the higher one), `original` itself when that
        is the next one, or None when there is nothing to step back to or the values
        cannot be compared.
    """
    if value is None or original is None or str(value) == str(original):
        return None
    spec = rule.get("step_by")
    if spec:
        scale = _Scale(spec, value)
        factor, add = _move(spec, scale)
        v, o = scale.parse(value), scale.parse(original)
        if v is None or o is None or v <= o or (factor is None and add is None):
            return None
        back = scale.down(v / factor if factor is not None else v - add)
        floor = scale.parse(spec.get("at_least"))
        if back <= o or back >= v or (floor is not None and back < floor):
            return str(original)
        return scale.fmt(back)
    v, o = _num(value), _num(original)
    if v is None or o is None or v == o:
        return None
    if ((rule.get("direction") or "up") == "up") != (v > o):
        return None                 # not past the original in the rule's direction
    between = [(n, str(s)) for s in rule.get("steps") or []
               for n in [_num(s)] if n is not None and min(v, o) < n < max(v, o)]
    if not between:
        return str(original)
    return (max(between) if v > o else min(between))[1]


def condition_ok(cond: str | None, cfg: dict, mode: str | None,
                 current_value: Callable, tried: set | None = None) -> bool:
    """Evaluate a rule condition. Five forms are supported, several joined with `&`.

    conf_set:<key> / env_set:<key> / unset:<path> / mode:<failure_mode> / not_moved:<path>

    conf_set and env_set check whether the submitted spec declares that knob.
    not_moved is true until an earlier attempt of this run was re-run with that setting
    changed (`tried`): a rule for a setting this run already tried falls to the next rule
    instead of moving the same setting again. A value kept from an earlier run that
    succeeded with it does not count: it worked then.
    Any other form is treated as not matching.
    """
    if not cond:
        return True
    if "&" in cond:
        return all(condition_ok(c.strip(), cfg, mode, current_value, tried)
                   for c in cond.split("&"))
    kind, _, val = cond.partition(":")
    if kind == "not_moved":
        return val not in (tried or ())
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
           default_value: Callable | None = None, originals: dict | None = None,
           tried: set | None = None) -> dict:
    """Pick the first rule whose condition holds and say what it asks for. No database
    access.

    Args:
        error_code: the classification the rules were looked up by.
        retryable: error_types.retryable, or None if the error_code is not registered.
        rules: remediation_rules rows for error_code, lowest priority first. Each has
            rule_id, condition and action; an adjust rule also target_path, direction,
            step_default and either steps (fixed values) or step_by (a relative step,
            see step_up); retry_after also delay_s. A row without an action
            is an adjust rule. `allowed_delays` is not read here: it only makes
            candidates for scoring (candidates.py), never the rule's answer.
        cfg: the failed run's config snapshot.
        mode: failure_mode, for rules whose condition is 'mode:<value>'.
        current_value: the job type's reader, (target_path, cfg) -> value or None.
        default_value: the job type's (target_path, cfg) -> the value in effect when the
            job set none, or None if it does not know. Asked before the rule's
            step_default, so a step is taken from what the job really ran with.
        originals: {target_path: the value the job had before any override}, for the
            settings an override already changed. A setting not in it starts here: its
            current value is its original.
        tried: the settings an earlier attempt of this run was re-run with changed, for
            `not_moved` conditions.

    Returns:
        Always `action`. For adjust: the rule, the from/to values and `original`. For retry and
        retry_after: the rule, its max_retries, delay_s and, if set, jitter_s. For escalate:
        no_suggest_reason, also when an adjust rule cannot move (ceiling, unmet
        condition) or nothing is registered.
    """
    exhausted = None            # the first fall_through lever that could not move
    for r in rules:
        if not condition_ok(r["condition"], cfg, mode, current_value, tried):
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
        cur_val = current_value(r["target_path"], cfg)
        if cur_val is None and default_value is not None:
            cur_val = default_value(r["target_path"], cfg)
        cur_val = str(cur_val) if cur_val is not None else r["step_default"]
        original = (originals or {}).get(r["target_path"]) or cur_val
        if r.get("step_by"):
            if cur_val is None:
                return _escalate(f"{r['target_path']} is not set and the rule has no "
                                 f"step_default to step from", r["rule_id"])
            nxt, why = step_up(r["step_by"], cur_val, original)
            if nxt is None:
                esc = _escalate(f"{r['target_path']} {why}", r["rule_id"])
                if not r.get("fall_through"):
                    return esc
                exhausted = exhausted or esc
                continue
            return {"action": ADJUST, "rule_id": r["rule_id"],
                    "suggest_path": r["target_path"], "suggest_from": cur_val,
                    "suggest_to": nxt, "direction": r["direction"], "original": original}
        steps = [str(s) for s in r["steps"]]
        if cur_val in steps:
            i = steps.index(cur_val)
            if i + 1 >= len(steps):
                esc = _escalate(f"{r['target_path']} has reached its ceiling of {cur_val}",
                                r["rule_id"])
                if not r.get("fall_through"):
                    return esc
                exhausted = exhausted or esc
                continue
            nxt = steps[i + 1]
        else:
            nxt = _beyond(steps, cur_val, r["direction"])
            if nxt is None:
                esc = _escalate(f"{r['target_path']} current value {cur_val} is outside "
                                f"the configured steps", r["rule_id"])
                if not r.get("fall_through"):
                    return esc
                exhausted = exhausted or esc
                continue
            cur_val = cur_val or "unset"
        return {"action": ADJUST, "rule_id": r["rule_id"], "suggest_path": r["target_path"],
                "suggest_from": cur_val, "suggest_to": nxt, "direction": r["direction"],
                "original": original}
    if retryable is False:
        return _escalate(f"{error_code} cannot be fixed by configuration or a re-run "
                         f"(retryable=false)")
    if exhausted:
        return exhausted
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
                              step_default, delay_s, max_retries, allowed_delays, jitter_s,
                              step_by, fall_through
                       FROM remediation_rules WHERE error_code = %s ORDER BY priority""",
                    (error_code,))
        rules = [dict(r) for r in cur.fetchall()]
    return (row["retryable"] if row else None), rules


def suggest(conn, error_code: str, cfg: dict, mode: str | None,
            current_value: Callable, default_value: Callable | None = None,
            originals: dict | None = None, tried: set | None = None) -> dict:
    """Look the rules up in Postgres and choose what to do. See choose()."""
    retryable, rules = load(conn, error_code)
    return choose(error_code, retryable, rules, cfg, mode, current_value, default_value,
                  originals, tried)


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
