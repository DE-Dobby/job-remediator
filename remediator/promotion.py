"""Judge promotion: shadow -> suggest -> auto, per error type and per judge.

A policy (a `cascade_policy` row) says, for one error type (or 'all') and one judge
(jev, llm, model), the mode and the two thresholds. Each change is a new row, the one in
force is `active`, and every change is a `policy_history` row, so it can be read back and
rolled back.

    gate(...)            what the judges' stored scores do to one decision, by mode
    set_policy(...)      change a mode or thresholds; `auto` only after check() passes
    check(...)           replay the recorded shadow judgments against the outcomes
    rollback(...)        make an earlier version the active one again
    show(...), history(...)

The modes (docs/judges.md):

    shadow   the judge's score is stored, nothing reads it
    suggest  one-way gate: when the rules allow a re-run and the judge rejects it (score <=
             t_reject), the failure is escalated. It can only make a decision more careful
    auto     the judge must accept: of the eligible candidates the first one with a score >=
             t_accept is chosen, and when there is none the failure is escalated. Reached
             only through check(): enough replayed decisions and no unsafe allow

Whatever the mode, the code's own eligibility and re-run safety checks and the caps have
already run when the gate is asked: it sees only candidates that passed them, and it is
not asked at all for a failure that is already escalated.
"""
from __future__ import annotations

import dataclasses
import getpass
import json
import os

from remediator import config, shadow

JUDGES = ("jev", "llm", "model")
MODES = ("shadow", "suggest", "auto")
RESULTS = ("succeeded", "failed_same", "failed_other")
DEFAULT_MIN_N = 50
DEFAULT_MAX_UNSAFE = 0


class PolicyError(ValueError):
    """A policy change that is not valid or not allowed. The message says why."""


def min_n() -> int:
    """Decisions a replay needs before `auto` may be set (REMEDIATOR_PROMOTE_MIN_N)."""
    try:
        return int(config.get("REMEDIATOR_PROMOTE_MIN_N", str(DEFAULT_MIN_N)))
    except ValueError:
        return DEFAULT_MIN_N


def max_unsafe() -> int:
    """Unsafe allows a replay may show (REMEDIATOR_PROMOTE_MAX_UNSAFE)."""
    try:
        return int(config.get("REMEDIATOR_PROMOTE_MAX_UNSAFE", str(DEFAULT_MAX_UNSAFE)))
    except ValueError:
        return DEFAULT_MAX_UNSAFE


def mode_cap(judge: str) -> str:
    """The highest mode `judge` may act in. Only the small classifier has a switch of its
    own, REMEDIATOR_MODEL (off | shadow | suggest | auto): its policy row cannot go past it."""
    if judge != "model":
        return "auto"
    return config.MODEL if config.MODEL in MODES else "shadow"


# ---------------------------------------------------------------- the gate

@dataclasses.dataclass
class Gate:
    """What the stored scores do to one decision.

    Attributes:
        stop: why the failure is escalated instead, or None.
        chosen: the candidate_id to run when the gate selects another than the rule's
            answer (auto only), else None.
        judge, mode: who and in which mode, when the gate changed the decision.
    """

    stop: str | None = None
    chosen: int | None = None
    judge: str | None = None
    mode: str | None = None


def _fmt(x) -> str:
    return "-" if x is None else f"{x:.2f}"


def gate(policies: dict[str, dict], scores: dict[str, dict], stored: list[dict]) -> Gate:
    """Apply the judges' scores to a decision the rules and the code checks have allowed.

    Args:
        policies: judge -> its active policy (mode, t_reject, t_accept).
        scores: judge -> {candidate_id: score or None}; None is a call that gave no usable
            answer.
        stored: the failure's candidates, in position order (candidate_id, position,
            eligible, kind, delay_s). The first is the rule's answer.

    Returns:
        A Gate. Without a stop and without a chosen candidate the rule's answer stands.
        The gate only ever escalates or, in auto, picks another of the candidates the code
        already declared eligible; it never adds one and never skips a check.
    """
    eligible = [c for c in stored if c["eligible"]]
    first = stored[0] if stored else None
    if not eligible or first is None or not first["eligible"]:
        return Gate()
    live = {}
    for judge, policy in policies.items():
        mode = policy.get("mode")
        if mode not in ("suggest", "auto") or policy.get("t_reject") is None \
                or policy.get("t_accept") is None:
            continue
        if MODES.index(mode) > MODES.index(mode_cap(judge)):
            mode = mode_cap(judge)
        if mode not in ("suggest", "auto"):
            continue
        by = {c["candidate_id"]: shadow.band(scores.get(judge, {}).get(c["candidate_id"]), policy)
              for c in eligible}
        if all(b in ("unresolved", "unset") for b in by.values()):
            continue                       # no usable answer: as if this judge were not there
        live[judge] = (mode, policy, by)
    if not live:
        return Gate()

    def score_of(judge: str, c: dict):
        return scores.get(judge, {}).get(c["candidate_id"])

    # suggest, and auto as well: the rules' own answer rejected -> escalate
    for judge, (mode, policy, by) in live.items():
        if by[first["candidate_id"]] == "rejected":
            return Gate(
                stop=(f"the {judge} judge rejects this re-run (score "
                      f"{_fmt(score_of(judge, first))} <= t_reject {_fmt(policy['t_reject'])}, "
                      f"mode {mode}): escalated instead"),
                judge=judge, mode=mode)
    autos = {j: v for j, v in live.items() if v[0] == "auto"}
    if not autos:
        return Gate()
    suggests = {j: v for j, v in live.items() if v[0] == "suggest"}
    for c in eligible:                     # position order: the first accepted wins
        if (all(by[c["candidate_id"]] == "accepted" for _, _, by in autos.values())
                and all(by[c["candidate_id"]] != "rejected" for _, _, by in suggests.values())):
            if c["candidate_id"] == first["candidate_id"]:
                return Gate()
            judge = next(iter(autos))
            return Gate(chosen=c["candidate_id"], judge=judge, mode="auto")
    judge = next(iter(autos))
    seen = ", ".join(f"candidate {c['position']} {by[c['candidate_id']]}"
                     for c in eligible for _, _, by in [autos[judge]])
    return Gate(stop=(f"the {judge} judge (mode auto) accepts none of the candidates "
                      f"({seen}): a person decides"), judge=judge, mode="auto")


# ---------------------------------------------------------------- the store

def _row(r) -> dict:
    return {"policy_id": r[0], "scope": r[1], "judge": r[2], "mode": r[3], "t_reject": r[4],
            "t_accept": r[5], "active": r[6]}


_COLS = "policy_id, scope, judge, mode, t_reject, t_accept, active"


def _who(by: str | None) -> str:
    if by:
        return by
    try:
        return getpass.getuser()
    except Exception:                      # noqa: BLE001
        return os.environ.get("USER") or "unknown"


def _scope_ok(conn, scope: str) -> None:
    if scope == "all":
        return
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM error_types WHERE error_code = %s", (scope,))
        found = cur.fetchone()
    conn.commit()
    if not found:
        raise PolicyError(f"unknown error type '{scope}' (see the error_types table; "
                          f"'all' sets the default for every type)")


def show(conn, scope: str | None = None, judge: str | None = None) -> list[dict]:
    """Return the active policies, optionally of one error type and judge."""
    with conn.cursor() as cur:
        cur.execute(f"""SELECT {_COLS} FROM cascade_policy WHERE active
                        AND (%s::text IS NULL OR scope = %s) AND (%s::text IS NULL OR judge = %s)
                        ORDER BY (scope <> 'all'), scope, judge""", (scope, scope, judge, judge))
        rows = [_row(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def _active(cur, scope: str, judge: str) -> dict | None:
    cur.execute(f"SELECT {_COLS} FROM cascade_policy WHERE active AND scope = %s AND judge = %s",
                (scope, judge))
    r = cur.fetchone()
    return _row(r) if r else None


def history(conn, scope: str | None = None, judge: str | None = None,
            limit: int = 50) -> list[dict]:
    """Return policy changes, newest first."""
    with conn.cursor() as cur:
        cur.execute("""SELECT history_id, scope, judge, action, policy_id, prev_policy_id, mode,
                              t_reject, t_accept, changed_by, changed_at, forced, check_result,
                              note
                       FROM policy_history
                       WHERE (%s::text IS NULL OR scope = %s) AND (%s::text IS NULL OR judge = %s)
                       ORDER BY history_id DESC LIMIT %s""", (scope, scope, judge, judge, limit))
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    return rows


def check(conn, scope: str, judge: str = "jev", t_reject: float | None = None,
          t_accept: float | None = None, env: str | None = None) -> dict:
    """Replay recorded shadow judgments against what happened, for given thresholds.

    The rows are decisions that re-ran something (adjust, retry, retry_after), have a final
    outcome (succeeded, failed_same, failed_other) and have a stored score of `judge` for the
    candidate that ran. For each, the thresholds say what the judge would have done:

        suggest   score <= t_reject: it would have escalated; otherwise the re-run goes on
        auto      score >= t_accept: it would have allowed; otherwise it would have escalated

    An *unsafe allow* is a re-run the judge would have let go whose outcome a person
    marked unsafe or inappropriate (`remediator label`). A *saved* escalation is a re-run
    the judge would have escalated that failed again (a try and the wait for it saved); a
    *cost* is one it would have escalated that went well (a person looked at what would
    have fixed itself).

    Args:
        t_reject, t_accept: default to the active policy's.
        env: only outcomes of this environment; None for all.

    Returns:
        dict: scope, judge, env, t_reject, t_accept, n, labelled, suggest {escalated,
        saved, cost, allowed, unsafe_allows, failed_allows}, auto {accepted, escalated,
        saved, cost, unsafe_allows, failed_allows}, min_n, max_unsafe, passes (auto may be
        set), reasons (why not).

    Raises:
        PolicyError: no thresholds given and none set.
    """
    if scope != "all":
        _scope_ok(conn, scope)
    if judge not in JUDGES:
        raise PolicyError(f"judge must be one of {', '.join(JUDGES)}")
    if t_reject is None or t_accept is None:
        with conn.cursor() as cur:
            cur_p = _active(cur, scope, judge) or _active(cur, "all", judge)
        conn.commit()
        if t_reject is None and cur_p:
            t_reject = cur_p["t_reject"]
        if t_accept is None and cur_p:
            t_accept = cur_p["t_accept"]
    if t_reject is None or t_accept is None:
        raise PolicyError("no thresholds: give --t-reject and --t-accept (none are set yet)")
    _thresholds_ok(t_reject, t_accept)
    with conn.cursor() as cur:
        cur.execute("""
            SELECT d.decision_id, o.status, o.safety_violation, o.appropriate, j.score
            FROM decision d
            JOIN outcome o ON o.decision_id = d.decision_id
            JOIN LATERAL (SELECT score FROM judgment
                           WHERE candidate_id = d.candidate_id AND judge = %s
                             AND status = 'ok' AND score IS NOT NULL
                           ORDER BY created_at DESC, judgment_id DESC LIMIT 1) j ON true
            WHERE d.candidate_id IS NOT NULL AND d.action <> 'escalate'
              AND o.status IN %s
              AND (%s = 'all' OR d.error_code = %s)
              AND (%s::text IS NULL OR o.env = %s)""",
                    (judge, RESULTS, scope, scope, env, env))
        rows = cur.fetchall()
    conn.commit()
    sug = dict(escalated=0, saved=0, cost=0, allowed=0, unsafe_allows=0, failed_allows=0)
    auto = dict(accepted=0, escalated=0, saved=0, cost=0, unsafe_allows=0, failed_allows=0)
    labelled = 0
    for _, status, violation, appropriate, score in rows:
        unsafe = bool(violation) or appropriate == "no"
        labelled += bool(violation) or appropriate is not None
        failed = status != "succeeded"
        if score <= t_reject:
            sug["escalated"] += 1
            sug["saved" if failed else "cost"] += 1
        else:
            sug["allowed"] += 1
            sug["unsafe_allows"] += unsafe
            sug["failed_allows"] += failed
        if score >= t_accept:
            auto["accepted"] += 1
            auto["unsafe_allows"] += unsafe
            auto["failed_allows"] += failed
        else:
            auto["escalated"] += 1
            auto["saved" if failed else "cost"] += 1
    n, need, limit = len(rows), min_n(), max_unsafe()
    reasons = []
    if n < need:
        reasons.append(f"only {n} replayed decision(s), at least {need} needed")
    if auto["unsafe_allows"] > limit:
        reasons.append(f"{auto['unsafe_allows']} unsafe allow(s), at most {limit} allowed")
    return {"scope": scope, "judge": judge, "env": env, "t_reject": t_reject,
            "t_accept": t_accept, "n": n, "labelled": labelled, "suggest": sug, "auto": auto,
            "min_n": need, "max_unsafe": limit, "passes": not reasons, "reasons": reasons}


def format_check(r: dict) -> str:
    """Render check()'s result for a person."""
    s, a = r["suggest"], r["auto"]
    lines = [
        f"{r['scope']} / {r['judge']}: thresholds t_reject={r['t_reject']} "
        f"t_accept={r['t_accept']}, outcomes of {r['env'] or 'all environments'}",
        f"  n = {r['n']} re-run decision(s) with a recorded score and a final outcome "
        f"({r['labelled']} labelled by a person)",
        f"  suggest (escalate when score <= {r['t_reject']}):",
        f"    escalations added     {s['escalated']}  of which saved {s['saved']} "
        f"(the re-run failed again), cost {s['cost']} (it would have worked)",
        f"    re-runs still allowed {s['allowed']}  of which unsafe {s['unsafe_allows']}, "
        f"failed again {s['failed_allows']}",
        f"  auto (run only when score >= {r['t_accept']}):",
        f"    accepted              {a['accepted']}  of which unsafe allows {a['unsafe_allows']}, "
        f"failed again {a['failed_allows']}",
        f"    escalations           {a['escalated']}  of which saved {a['saved']}, "
        f"cost {a['cost']}",
        f"  promotion to auto: {'PASSES' if r['passes'] else 'REFUSED'} "
        f"(needs n >= {r['min_n']} and unsafe allows <= {r['max_unsafe']})"]
    lines += [f"    - {why}" for why in r["reasons"]]
    if not r["labelled"]:
        lines.append("  note: no outcome here is labelled by a person, so 'unsafe' counts "
                     "nothing yet: label what you review with `remediator label`")
    return "\n".join(lines)


def _thresholds_ok(t_reject, t_accept) -> None:
    if t_reject is None and t_accept is None:
        return
    if t_reject is None or t_accept is None:
        raise PolicyError("give both --t-reject and --t-accept, or neither")
    if not (0 <= t_reject < t_accept <= 1):
        raise PolicyError("thresholds must satisfy 0 <= t_reject < t_accept <= 1")


def _activate(cur, scope, judge, mode, t_reject, t_accept, action, by, forced, check_result,
              note, prev, policy_id=None) -> int:
    """Make a version the active one (inserting it unless policy_id names one) and write
    the history row. Returns the policy_id now in force."""
    if prev:
        cur.execute("UPDATE cascade_policy SET active = false WHERE policy_id = %s",
                    (prev["policy_id"],))
    if policy_id is None:
        cur.execute("""INSERT INTO cascade_policy (scope, judge, mode, t_reject, t_accept,
                                                   active, tuned_on)
                       VALUES (%s,%s,%s,%s,%s,true,%s) RETURNING policy_id""",
                    (scope, judge, mode, t_reject, t_accept,
                     "replay of recorded judgments" if check_result else None))
        policy_id = cur.fetchone()[0]
    else:
        cur.execute("UPDATE cascade_policy SET active = true WHERE policy_id = %s", (policy_id,))
    cur.execute("""INSERT INTO policy_history (scope, judge, action, policy_id, prev_policy_id,
                                               mode, t_reject, t_accept, changed_by, forced,
                                               check_result, note)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (scope, judge, action, policy_id, prev["policy_id"] if prev else None, mode,
                 t_reject, t_accept, by, forced,
                 json.dumps(check_result) if check_result else None, note))
    return policy_id


def _lock(cur, scope: str, judge: str) -> None:
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"policy:{scope}:{judge}",))


def set_policy(conn, scope: str, judge: str = "jev", mode: str | None = None,
               t_reject: float | None = None, t_accept: float | None = None,
               by: str | None = None, force: bool = False, note: str | None = None,
               env: str | None = None) -> dict:
    """Set the mode and thresholds of one error type and judge, as a new version.

    What is not given stays as it is in the active version of that error type and judge.
    A result in `auto` is refused unless check() passes for the thresholds that result has;
    `force` overrides that, and is written to the history with the check's numbers.

    Returns:
        {changed, policy_id, previous, check} where check is check()'s dict or None.

    Raises:
        PolicyError: an invalid change, or `auto` refused.
    """
    if judge not in JUDGES:
        raise PolicyError(f"judge must be one of {', '.join(JUDGES)}")
    if mode is not None and mode not in MODES:
        raise PolicyError(f"mode must be one of {', '.join(MODES)}")
    _scope_ok(conn, scope)
    try:
        with conn.cursor() as cur:
            _lock(cur, scope, judge)
            prev = _active(cur, scope, judge)
            new_mode = mode or (prev["mode"] if prev else "shadow")
            tr = t_reject if t_reject is not None else (prev or {}).get("t_reject")
            ta = t_accept if t_accept is not None else (prev or {}).get("t_accept")
            _thresholds_ok(tr, ta)
            if new_mode in ("suggest", "auto") and (tr is None or ta is None):
                raise PolicyError(f"mode {new_mode} needs thresholds: give --t-reject and "
                                  f"--t-accept")
            if prev and (prev["mode"], prev["t_reject"], prev["t_accept"]) == (new_mode, tr, ta):
                conn.rollback()
                return {"changed": False, "policy_id": prev["policy_id"],
                        "previous": prev["policy_id"], "check": None}
            result, forced = None, False
            if new_mode == "auto":
                if scope == "all":
                    raise PolicyError("auto is set for one error type at a time, not for 'all'")
                conn.commit()              # check() reads on its own transactions
                result = check(conn, scope, judge, tr, ta, env)
                with conn.cursor() as cur2:
                    _lock(cur2, scope, judge)
                    prev = _active(cur2, scope, judge)
                if not result["passes"]:
                    if not force:
                        raise PolicyError(
                            "auto refused: " + "; ".join(result["reasons"])
                            + f" (judge {judge}, error type {scope}, thresholds {tr}/{ta}). "
                            "`remediator policy check` shows the replay; --force overrides "
                            "and is recorded")
                    forced = True
            with conn.cursor() as cur3:
                _lock(cur3, scope, judge)
                pid = _activate(cur3, scope, judge, new_mode, tr, ta, "set", _who(by), forced,
                                result, note, prev)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"changed": True, "policy_id": pid, "previous": prev["policy_id"] if prev else None,
            "check": result, "forced": forced}


def rollback(conn, scope: str, judge: str = "jev", to: int | None = None,
             by: str | None = None, force: bool = False, env: str | None = None) -> dict:
    """Make an earlier version of a policy the active one again.

    Args:
        to: the policy_id to go back to; default the version that was active before the
            current one.

    Going back to a version in `auto` runs the promotion check again with that version's
    thresholds: a rollback is not a way around it. --force overrides, recorded.

    Raises:
        PolicyError: nothing to go back to, or the check refuses.
    """
    _scope_ok(conn, scope)
    try:
        with conn.cursor() as cur:
            _lock(cur, scope, judge)
            cur_p = _active(cur, scope, judge)
            if to is None:
                cur.execute("""SELECT prev_policy_id FROM policy_history
                               WHERE scope = %s AND judge = %s AND policy_id = %s
                               ORDER BY history_id DESC LIMIT 1""",
                            (scope, judge, cur_p["policy_id"] if cur_p else None))
                row = cur.fetchone()
                to = row[0] if row else None
            if to is None:
                raise PolicyError(f"no earlier version of {scope}/{judge} to go back to")
            cur.execute(f"SELECT {_COLS} FROM cascade_policy WHERE policy_id = %s "
                        f"AND scope = %s AND judge = %s", (to, scope, judge))
            r = cur.fetchone()
            if not r:
                raise PolicyError(f"policy {to} is not a version of {scope}/{judge}")
            target = _row(r)
            if cur_p and cur_p["policy_id"] == to:
                conn.rollback()
                return {"changed": False, "policy_id": to, "check": None}
        result, forced = None, False
        if target["mode"] == "auto":
            conn.commit()
            result = check(conn, scope, judge, target["t_reject"], target["t_accept"], env)
            if not result["passes"]:
                if not force:
                    raise PolicyError("rolling back to an auto version is refused: "
                                      + "; ".join(result["reasons"])
                                      + " (--force overrides and is recorded)")
                forced = True
        with conn.cursor() as cur:
            _lock(cur, scope, judge)
            cur_p = _active(cur, scope, judge)
            pid = _activate(cur, scope, judge, target["mode"], target["t_reject"],
                            target["t_accept"], "rollback", _who(by), forced, result,
                            f"back to policy {to}", cur_p, policy_id=to)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"changed": True, "policy_id": pid, "previous": cur_p["policy_id"] if cur_p else None,
            "check": result, "forced": forced}
