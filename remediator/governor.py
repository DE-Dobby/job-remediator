"""The kill switch and the global budgets: what stops an automatic re-run no matter what
the rules say. See docs/safety-limits.md.

Checked on every judgment that would re-run (adjust, retry, retry_after), against the
ledger, so a pause set with `remediator pause` is in force at the next decision of every
worker, with no restart of Airflow and no cache. Three things stop a re-run, and each makes
the decision `escalate` with the reason written in it:

    paused    a pause covers it: global, this DAG, or this error type
    budget    too many automatic re-runs in the last hour or day (global and per DAG), or
              too much memory raised in the last hour
    trip      many distinct jobs failed within a short window: the remediator treats it as
              an incident, pauses itself for a while and tells a person once

It only ever stops a re-run. It never turns one on, and a decision that was already an
escalation, or one recorded in observe mode, is not touched.

Budgets are soft by the number of judgments running at the same moment: two workers that
read the same count may both pass. A pause is exact.
"""
from __future__ import annotations

import dataclasses
import datetime
import getpass

from remediator import config, ledger, notify, rules

_MIB = 2**20


@dataclasses.dataclass(frozen=True)
class Verdict:
    """Why a re-run is not made.

    Attributes:
        kind: 'paused', 'budget' or 'trip'.
        reason: the sentence stored as the decision's reason.
        key: what makes two notifications the same message. A budget is told once per
            window, a trip once per pause; a pause is told once per failure (key None).
        title: the headline of the one message for a budget or a trip.
    """

    kind: str
    reason: str
    key: str | None = None
    title: str = ""


def who() -> str:
    """The user running this, for the ledger."""
    try:
        return getpass.getuser()
    except Exception:                      # noqa: BLE001
        return "unknown"


def _mem_increase_mb(path: str | None, old, new) -> float:
    """How much a memory setting went up, in MiB; 0 for a setting that is not memory."""
    if not path or "memory" not in path.lower():
        return 0.0
    a, b = rules._num(old), rules._num(new)
    if a is None or b is None or b <= a:
        return 0.0
    # a bare number is MiB, as Spark reads its memory settings
    a, b = (a if not str(old).strip().lower()[-1:].isalpha() else a / _MIB,
            b if not str(new).strip().lower()[-1:].isalpha() else b / _MIB)
    return b - a


def _describe_pause(p: dict) -> str:
    scope = "global" if p["scope"] == "global" else f"{p['scope']} {p['target']}"
    until = f" until {p['expires_at']:%Y-%m-%d %H:%M}Z" if p.get("expires_at") else ""
    why = f": {p['reason']}" if p.get("reason") else ""
    return (f"paused ({scope}{', automatic trip' if p['source'] == 'auto' else ''}{until}){why}; "
            f"not re-run, `remediator resume` ends a pause")


def _window(now: datetime.datetime, per: str) -> str:
    return f"{now:%Y-%m-%dT%H}" if per == "hour" else f"{now:%Y-%m-%d}"


def check(conn, run, cls: dict, sug: dict, log=print, led=ledger, exclude=None) -> Verdict | None:
    """Return why this judgment's re-run must not be made, or None to let it through.

    Args:
        run: the failed attempt (its DAG is the per-DAG scope).
        cls: the classification (its error code is the per-type scope).
        led: the ledger module (core passes its own, so a test can replace it).
        sug: the rule's suggestion; for an adjust, its path, from and to give the memory
            this re-run would add.

    Raises nothing the caller must handle differently from any ledger error: a ledger
    that cannot be read fails the judgment, as it does everywhere else.
    """
    code = cls.get("error_code")
    dag = run.workflow_id or ""
    snap = led.govern_snapshot(conn, dag, code, config.ENV, max(config.TRIP_WINDOW_S, 1),
                               **({"exclude": exclude} if exclude is not None else {}))
    if snap["pauses"]:
        p = snap["pauses"][0]
        key = f"trip:{p['pause_id']}" if p["source"] == "auto" else None
        return Verdict("trip" if key else "paused", _describe_pause(p), key,
                       "automatic pause: many jobs failed" if key else "")
    now = led.now(conn)
    n = config.TRIP_JOBS
    if n > 0 and snap["failing_jobs"] >= n:
        reason = (f"{snap['failing_jobs']} distinct jobs failed within {config.TRIP_WINDOW_S}s "
                  f"(limit {n}): treated as an incident")
        p, made = led.add_pause(conn, "global", "", reason, "remediator",
                                   config.TRIP_PAUSE_S, source="auto")
        if made:
            log(f"TRIP: {reason}; automatic re-runs paused for {config.TRIP_PAUSE_S}s")
        return Verdict("trip", _describe_pause(p), f"trip:{p['pause_id']}",
                       "automatic pause: many jobs failed")
    r = snap["reruns"]
    for per, limit_all, limit_dag, used_all, used_dag in (
            ("hour", config.BUDGET_RERUNS_PER_HOUR, config.BUDGET_DAG_RERUNS_PER_HOUR,
             r["global_hour"], r["dag_hour"]),
            ("day", config.BUDGET_RERUNS_PER_DAY, config.BUDGET_DAG_RERUNS_PER_DAY,
             r["global_day"], r["dag_day"])):
        if limit_all > 0 and used_all >= limit_all:
            return Verdict("budget", f"re-run budget used up: {used_all} automatic re-runs in "
                           f"the last {per} (limit {limit_all}); not re-run",
                           f"budget:global_reruns_{per}:{_window(now, per)}",
                           f"re-run budget used up ({limit_all} per {per})")
        if limit_dag > 0 and dag and used_dag >= limit_dag:
            return Verdict("budget", f"re-run budget of DAG {dag} used up: {used_dag} automatic "
                           f"re-runs in the last {per} (limit {limit_dag}); not re-run",
                           f"budget:dag_reruns_{per}:{dag}:{_window(now, per)}",
                           f"re-run budget of DAG {dag} used up ({limit_dag} per {per})")
    cap = config.BUDGET_MEMORY_MB_PER_HOUR
    if cap > 0 and sug.get("action") == rules.ADJUST:
        used = sum(_mem_increase_mb(*a) for a in snap["adjusts"])
        add = _mem_increase_mb(sug.get("suggest_path"), sug.get("suggest_from"),
                               sug.get("suggest_to"))
        if add > 0 and used + add > cap:
            return Verdict("budget", f"memory budget used up: {used:.0f} MiB already raised in "
                           f"the last hour, this adjust adds {add:.0f} MiB (limit {cap} MiB); "
                           f"not re-run", f"budget:memory_hour:{_window(now, 'hour')}",
                           f"memory budget used up ({cap} MiB per hour)")
    return None


def paused_reason(conn, run, error_code: str | None) -> str | None:
    """The reason a pause is in force for this run, or None. For a re-run decided earlier
    that has not been made yet (a queued retry_after): a pause set since stops it too."""
    snap = ledger.govern_snapshot(conn, run.workflow_id or "", error_code, config.ENV, 1)
    return _describe_pause(snap["pauses"][0]) if snap["pauses"] else None


def event(v: Verdict, run) -> notify.Event:
    """The one message for a budget or a trip (the first failure that hit it)."""
    where = "/".join(p for p in (run.workflow_id, run.task_id) if p) or run.job
    return notify.Event(
        kind=v.kind, key=v.key, title=v.title, job=run.job, dag=run.workflow_id,
        task=run.task_id or run.job, run=str(run.run_key or ""), attempt=run.attempt,
        why=v.reason, evidence=[f"first failure stopped by it: {where}"])


# ---------------------------------------------------------------- the commands

def parse_duration(text: str | None) -> float | None:
    """Seconds in '90s', '30m', '12h' or '2d'; None for None. ValueError otherwise."""
    if not text:
        return None
    t = text.strip().lower()
    unit = {"s": 1, "m": 60, "h": 3600, "d": 86400}.get(t[-1:])
    if unit is None:
        raise ValueError(f"'{text}' is not a duration: use 90s, 30m, 12h or 2d")
    try:
        n = float(t[:-1])
    except ValueError:
        raise ValueError(f"'{text}' is not a duration: use 90s, 30m, 12h or 2d") from None
    if n <= 0:
        raise ValueError("a duration must be positive")
    return n * unit


def pause_command(conn, dag: str | None, error_type: str | None, reason: str,
                  for_: str | None, by: str | None) -> str:
    """`remediator pause`: stop automatic re-runs for one scope. Returns the line to print."""
    if dag and error_type:
        raise ValueError("pause one scope at a time: --dag or --error-type, not both")
    scope, target = ("dag", dag) if dag else ("error_type", error_type) if error_type \
        else ("global", "")
    row, made = ledger.add_pause(conn, scope, target, reason or "", by or who(),
                                 parse_duration(for_))
    label = scope if scope == "global" else f"{scope} {target}"
    if not made:
        return (f"already paused ({label}) since {row['paused_at']:%Y-%m-%d %H:%M:%S} by "
                f"{row['paused_by']}; unchanged")
    return (f"paused ({label}): every worker stops its automatic re-runs at the next "
            f"decision, escalating instead; `remediator resume` ends it")


def resume_command(conn, dag: str | None, error_type: str | None, everything: bool,
                   by: str | None) -> str:
    """`remediator resume`: end a pause (the global one without options)."""
    if sum(map(bool, (dag, error_type, everything))) > 1:
        raise ValueError("resume one scope at a time: --dag, --error-type or --all")
    scope, target = (None, "") if everything else ("dag", dag) if dag \
        else ("error_type", error_type) if error_type else ("global", "")
    n = ledger.end_pause(conn, scope, target, by or who())
    return f"{n} pause(s) ended" if n else "nothing was paused there"


def paused_lines(conn, as_json: bool = False) -> str:
    """`remediator paused`: the active pauses and the budgets' limits."""
    rows = ledger.list_pauses(conn)
    limits = {
        "reruns_per_hour": config.BUDGET_RERUNS_PER_HOUR,
        "reruns_per_day": config.BUDGET_RERUNS_PER_DAY,
        "dag_reruns_per_hour": config.BUDGET_DAG_RERUNS_PER_HOUR,
        "dag_reruns_per_day": config.BUDGET_DAG_RERUNS_PER_DAY,
        "memory_mb_per_hour": config.BUDGET_MEMORY_MB_PER_HOUR,
        "trip_jobs": config.TRIP_JOBS, "trip_window_s": config.TRIP_WINDOW_S,
        "trip_pause_s": config.TRIP_PAUSE_S}
    if as_json:
        import json
        return json.dumps({"pauses": rows, "limits": limits}, indent=2, default=str)
    out = [f"{len(rows)} active pause(s)" if rows else "nothing is paused"]
    for r in rows:
        scope = "global" if r["scope"] == "global" else f"{r['scope']} {r['target']}"
        until = f" until {r['expires_at']:%Y-%m-%d %H:%M}Z" if r["expires_at"] else ""
        out.append(f"  {scope:<30} {r['source']:<6} since {r['paused_at']:%Y-%m-%d %H:%M}Z "
                   f"by {r['paused_by']}{until}" + (f" - {r['reason']}" if r["reason"] else ""))
    out.append("limits (0 = none): " + ", ".join(f"{k}={v}" for k, v in limits.items()))
    return "\n".join(out)
