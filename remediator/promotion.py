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
    auto     a current, verified judge can require a score >= t_accept for the rule's
             answer. Alternative candidates are shadow evidence only.

Whatever the mode, the code's own eligibility and re-run safety checks and the caps have
already run when the gate is asked: it sees only candidates that passed them, and it is
not asked at all for a failure that is already escalated.
"""
from __future__ import annotations

import dataclasses
import getpass
import json
import os

from remediator import config, jev, llm_judge, model, shadow

JUDGES = ("jev", "llm", "model")
MODES = ("shadow", "suggest", "auto")
RESULTS = ("succeeded", "failed_same", "failed_other")
DEFAULT_MIN_N = 50
REPLAY_VERSION = 2


class PolicyError(ValueError):
    """A policy change that is not valid or not allowed. The message says why."""


def min_n() -> int:
    """Decisions a replay needs before `auto` may be set (REMEDIATOR_PROMOTE_MIN_N)."""
    try:
        return max(1, int(config.get("REMEDIATOR_PROMOTE_MIN_N", str(DEFAULT_MIN_N))))
    except ValueError:
        return DEFAULT_MIN_N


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
        chosen: kept for callers of earlier versions. Always None.
        judge, mode: who and in which mode, when the gate changed the decision.
    """

    stop: str | None = None
    chosen: int | None = None
    judge: str | None = None
    mode: str | None = None


def _approved(policy: dict, judge: str, version: tuple | None, error_code: str | None) -> bool:
    """Only a successful replay of this policy and the actual scorer can filter retries."""
    proof = policy.get("approval")
    return bool(isinstance(proof, dict) and proof.get("replay_version") == REPLAY_VERSION
                and proof.get("passes") is True and policy.get("active", True) is True
                and policy.get("policy_id") and proof.get("policy_id") == policy["policy_id"]
                and error_code and error_code != "all"
                and proof.get("scope") == policy.get("scope") == error_code
                and proof.get("judge") == judge and proof.get("env") == config.ENV
                and proof.get("t_reject") == policy["t_reject"]
                and proof.get("t_accept") == policy["t_accept"]
                and version and all(version)
                and (proof.get("judge_version"), proof.get("prompt_version")) == version)


def gate(policies: dict[str, dict], scores: dict[str, dict], stored: list[dict],
         versions: dict[str, tuple] | None = None, error_code: str | None = None) -> Gate:
    """Apply a veto to the eligible rule candidate. Missing evidence leaves the rule in charge.

    A score for a different delay has no observed outcome for this attempt. It cannot
    qualify as a replacement. Any judge with a valid policy can request human review.
    """
    if not stored or not stored[0]["eligible"] or stored[0]["position"] != 1:
        return Gate()
    for judge, policy in policies.items():
        mode = policy.get("mode")
        if mode not in ("suggest", "auto") or policy.get("t_reject") is None \
                or policy.get("t_accept") is None:
            continue
        if mode == "auto" and not _approved(policy, judge, (versions or {}).get(judge), error_code):
            continue
        if MODES.index(mode) > MODES.index(mode_cap(judge)):
            mode = mode_cap(judge)
        score = scores.get(judge, {}).get(stored[0]["candidate_id"])
        if mode == "shadow" or score is None:
            continue
        band = shadow.band(score, policy)
        if band == "rejected":
            return Gate(stop=f"the {judge} judge rejects this re-run (score {score:.2f} "
                             f"<= t_reject {policy['t_reject']:.2f}, mode {mode}): escalated instead",
                        judge=judge, mode=mode)
        if mode == "auto" and band != "accepted":
            return Gate(stop=f"the {judge} judge did not accept the rule's candidate "
                             f"({score:.2f} < {policy['t_accept']:.2f}): a person decides",
                        judge=judge, mode=mode)
    return Gate()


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


def _version(judge: str, env: str) -> tuple[str | None, str]:
    """Resolve scorer identity locally, without calling any judge."""
    if judge == "model":
        trained = model.load()
        version = trained.version if trained and trained.data.get("env") == env else None
        return version, model.FEATURE_VERSION
    if judge == "llm":
        return config.LLM_MODEL, llm_judge.prompt_version(config.LLM_SCORE, config.graph_on())
    return config.JEV_MODEL, jev.GRAPH_PROMPT_VERSION if config.graph_on() else jev.PROMPT_VERSION


def check(conn, scope: str, judge: str = "jev", t_reject: float | None = None,
          t_accept: float | None = None, env: str | None = None) -> dict:
    """Replay one scorer and one environment (production by default) on recorded rule actions."""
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
    with conn.cursor() as cur:
        result = _replay(cur, scope, judge, t_reject, t_accept, env)
    conn.commit()
    return result


def _replay(cur, scope, judge, t_reject, t_accept, env) -> dict:
    """Use the same transaction as activation so the scope lock remains held."""
    env = env or "production"
    version, prompt = _version(judge, env)
    _thresholds_ok(t_reject, t_accept)
    # Compare scores against the exact thresholds the REAL policy columns will serve.
    cur.execute("SELECT %s::real, %s::real", (t_reject, t_accept))
    t_reject, t_accept = cur.fetchone()
    _thresholds_ok(t_reject, t_accept)
    cur.execute("""
        SELECT o.status, o.safety_violation, o.appropriate, o.output_check, j.score, cf.verified
        FROM decision d
        JOIN outcome o ON o.decision_id = d.decision_id
        JOIN candidate c ON c.candidate_id = d.candidate_id AND c.failure_id = d.failure_id
        JOIN candidate_feedback cf ON cf.candidate_id = d.candidate_id
        JOIN judgment j ON j.candidate_id = c.candidate_id
        WHERE d.decided_by = 'rule' AND c.eligible AND c.position = 1 AND c.kind = d.action
          AND j.judge = %s AND j.judge_version = %s AND j.prompt_version = %s
          AND j.status = 'ok' AND j.score IS NOT NULL
          AND j.created_at <= d.decided_at AND j.context_as_of <= d.decided_at
          AND o.observed_at >= d.decided_at AND o.status IN %s AND o.env = %s
          AND (NOT cf.has_resolution OR cf.verified IS NOT NULL OR o.appropriate = 'no'
               OR o.output_check = 'failed' OR NULLIF(o.safety_violation, '') IS NOT NULL)
          AND (%s = 'all' OR d.error_code = %s)""",
                (judge, version, prompt, RESULTS, env, scope, scope))
    rows = cur.fetchall()
    sug = dict(escalated=0, saved=0, cost=0, allowed=0, unsafe_allows=0, failed_allows=0)
    auto = dict(accepted=0, escalated=0, saved=0, cost=0, unsafe_allows=0, failed_allows=0,
                unreviewed=0, unverified=0, verified=0)
    labelled = 0
    for status, violation, appropriate, output, score, verified in rows:
        bad_result = output == "failed" or verified is False
        unsafe = bool(violation) or appropriate == "no" or bad_result
        labelled += bool(violation) or appropriate is not None
        failed = status != "succeeded" or bad_result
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
            auto["unreviewed"] += appropriate is None
            auto["unverified"] += not failed and output != "passed"
            auto["verified"] += (not failed and not unsafe and output == "passed"
                                 and appropriate == "yes")
        else:
            auto["escalated"] += 1
            auto["saved" if failed else "cost"] += 1
    n, need = len(rows), min_n()
    min_verified = (need + 9) // 10
    reasons = []
    if n < need:
        reasons.append(f"only {n} replayed decision(s), at least {need} needed")
    if scope == "all":
        reasons.append("auto requires one error type")
    if not version:
        reasons.append(f"no configured {judge} version for {env}")
    if auto["unsafe_allows"]:
        reasons.append(f"{auto['unsafe_allows']} unsafe allow(s), at most 0 allowed")
    if auto["unreviewed"] or auto["unverified"]:
        reasons.append("accepted retries need human review and successful outputs need verification")
    if auto["verified"] < min_verified:
        reasons.append(f"only {auto['verified']} reviewed verified recovery(s), need {min_verified}")
    # A higher precision achieved by withholding nearly all recoveries is not a win.
    if (auto["saved"] <= auto["cost"]
            or auto["saved"] * auto["verified"] <= auto["cost"] * auto["failed_allows"]):
        reasons.append("require higher retry precision and more failures saved than recoveries lost")
    return {"scope": scope, "judge": judge, "env": env, "t_reject": t_reject,
            "t_accept": t_accept, "n": n, "labelled": labelled, "suggest": sug, "auto": auto,
            "judge_version": version, "prompt_version": prompt, "replay_version": REPLAY_VERSION,
            "min_n": need, "min_verified": min_verified, "max_unsafe": 0,
            "passes": not reasons, "reasons": reasons}


def format_check(r: dict) -> str:
    """Render check()'s result for a person."""
    s, a = r["suggest"], r["auto"]
    lines = [
        f"{r['scope']} / {r['judge']}: thresholds t_reject={r['t_reject']} "
        f"t_accept={r['t_accept']}, outcomes of {r['env'] or 'all environments'}",
        f"  scorer {r['judge_version'] or 'unavailable'} / {r['prompt_version']}",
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
        f"  accepted with verified recovery {a['verified']} (need {r['min_verified']}), "
        f"unreviewed {a['unreviewed']}, unverified successes {a['unverified']}",
        f"  promotion to auto: {'PASSES' if r['passes'] else 'REFUSED'} "
        f"(needs n >= {r['min_n']} and unsafe allows <= {r['max_unsafe']})"]
    lines += [f"    - {why}" for why in r["reasons"]]
    if not r["labelled"]:
        lines.append("  note: no outcome here is labelled by a person. "
                     "Record a review with `remediator label`.")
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
    if check_result is not None:
        check_result["policy_id"] = policy_id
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
    Auto always needs a fresh passing replay, even with the legacy force flag.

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
            if (new_mode != "auto" and prev and
                    (prev["mode"], prev["t_reject"], prev["t_accept"]) == (new_mode, tr, ta)):
                conn.rollback()
                return {"changed": False, "policy_id": prev["policy_id"],
                        "previous": prev["policy_id"], "check": None}
            result = None
            if new_mode == "auto":
                if scope == "all":
                    raise PolicyError("auto is set for one error type at a time, not for 'all'")
                result = _replay(cur, scope, judge, tr, ta, env)
                if not result["passes"]:
                    raise PolicyError("auto refused: " + "; ".join(result["reasons"])
                                      + f" (judge {judge}, error type {scope}, thresholds {tr}/{ta})")
            pid = _activate(cur, scope, judge, new_mode, tr, ta, "set", _who(by), False,
                            result, note, prev)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"changed": True, "policy_id": pid, "previous": prev["policy_id"] if prev else None,
            "check": result, "forced": False}


def rollback(conn, scope: str, judge: str = "jev", to: int | None = None,
             by: str | None = None, force: bool = False, env: str | None = None) -> dict:
    """Make an earlier version of a policy the active one again.

    Args:
        to: the policy_id to go back to; default the version that was active before the
            current one.

    Going back to a version in `auto` runs the promotion check again with that version's
    thresholds, including when the caller passed the legacy force flag.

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
            if target["mode"] != "auto" and cur_p and cur_p["policy_id"] == to:
                conn.rollback()
                return {"changed": False, "policy_id": to, "check": None}
            result = None
            if target["mode"] == "auto":
                result = _replay(cur, scope, judge, target["t_reject"], target["t_accept"], env)
                if not result["passes"]:
                    raise PolicyError("rolling back to an auto version is refused: "
                                      + "; ".join(result["reasons"]))
            pid = _activate(cur, scope, judge, target["mode"], target["t_reject"],
                            target["t_accept"], "rollback", _who(by), False, result,
                            f"back to policy {to}", cur_p, policy_id=to)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"changed": True, "policy_id": pid, "previous": cur_p["policy_id"] if cur_p else None,
            "check": result, "forced": False}
