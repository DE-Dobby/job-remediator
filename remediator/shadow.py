"""Shadow scoring: ask Jev about every eligible candidate and store what it said.

The decision does not read any of it. In shadow mode the rule decides exactly as it
does without a model; the stored scores are what thresholds are later tuned on
(docs/ontology.md, sections 6 and 7).

    build_context(...)   the allow-listed facts about one failure, one candidate and what
                         that candidate's action did before
    band(score, policy)  accepted / rejected / ambiguous, once a policy has thresholds
    score(...)           one Jev call per eligible candidate, stored; never raises

What may be sent is decided in build_context and nowhere else: categories, signal keys
from the fixed vocabulary, ranges, counts, and the candidate's own knob. No log line, no
message, no other configuration value, no job, table, pod or host name.
"""
from __future__ import annotations

import time

from remediator import config, jev

UNKNOWN = "unknown"
JUDGE = "jev"


def _record(counts: dict | None) -> str:
    """Say what followed an action before, in words: a model reads '2 of 3' better than
    three counters, and a string made here holds nothing a job wrote."""
    if counts is None:
        return UNKNOWN
    done = counts.get("succeeded", 0)
    tried = done + counts.get("failed_same", 0) + counts.get("failed_other", 0)
    if not tried:
        return "never tried"
    if not done:
        return f"failed again {tried} of {tried} times"
    return f"completed {done} of {tried} times"


def _action(candidate: dict) -> str:
    """Say the candidate as one plain sentence, from its kind and its own knob."""
    if candidate["kind"] == "adjust":
        return (f"change {candidate.get('target_path')} from {candidate.get('from_value')} "
                f"to {candidate.get('to_value')} and re-run")
    if candidate["kind"] == "retry":
        return "re-run immediately with no change"
    return f"re-run with no change after waiting {candidate.get('delay_s')} seconds"


def build_context(*, run, cls: dict, signal_keys: list[str], max_tries: int,
                  group: dict | None, candidate: dict, evidence: dict | None,
                  precedent: dict | None, ladder: dict | None,
                  graph: dict | None = None) -> dict:
    """Build the state Jev is asked about, from an allow-list.

    Three parts: what failed and what points to the cause, what is proposed, and what
    the same action did before. The last is what the score mostly moves on: on the
    evaluation set (jev_eval) a state of raw counters and unknowns kept every score near
    0.5, and the same facts said shortly spread them.

    Args:
        run: the failed attempt (only its attempt number is used).
        cls: the classification (only error_code and failure_mode are used).
        signal_keys: the failure's fixed-vocabulary signal keys.
        group: ledger.group_commit_conflict() output, or None for other error types.
        candidate: the candidate being scored.
        evidence: the job type's ranges behind the classification, or None. A range
            that says nothing ('unknown', 'none') is left out.
        precedent: ledger.precedents() output for this candidate, or None if it could
            not be read; then every record is 'unknown', not 'never tried'.
        ladder: candidates.ladder() output, or None when it does not apply.
        graph: graph.context.facts() output: what the graph says about the failure's
            neighbours, as categories. Left out of the state when None.
    """
    p = precedent or {}
    state = {
        "failure": {
            "error_type": cls["error_code"], "failure_mode": cls.get("failure_mode") or UNKNOWN,
            "attempt": run.attempt, "attempts_allowed": max_tries,
            "signals": sorted(signal_keys),
            "evidence": {k: v for k, v in (evidence or {}).items() if v not in (UNKNOWN, "none")},
            "other_jobs_failing_on_same_table": (
                "not applicable" if group is None or "declared" not in group else
                group["others"] if group["declared"] else UNKNOWN)},
        "candidate": {"action": _action(candidate), "kind": candidate["kind"],
                      "changes_a_setting": candidate["kind"] == "adjust",
                      "ladder": ladder or "not applicable"},
        "track_record": {
            "this_exact_change_on_this_job": _record(p.get("job_value")),
            "this_kind_of_change_on_this_job": _record(p.get("job_action")),
            "this_exact_change_on_other_jobs_with_this_error": _record(p.get("others_error_value")),
            "this_kind_of_change_on_other_jobs_with_this_error":
                _record(p.get("others_error_action")),
            "already_tried_in_this_run": _record(p.get("run_value"))},
    }
    if graph is not None:
        state["graph"] = graph
    return state


def band(score: float | None, policy: dict | None) -> str:
    """Place a score against a policy's thresholds.

    Returns:
        'accepted', 'rejected' or 'ambiguous'; 'unresolved' without a score; 'unset' when
        the policy has no thresholds yet (the first version: nothing is tuned).
    """
    if score is None:
        return "unresolved"
    if not policy or policy.get("t_accept") is None or policy.get("t_reject") is None:
        return "unset"
    if score >= policy["t_accept"]:
        return "accepted"
    if score <= policy["t_reject"]:
        return "rejected"
    return "ambiguous"


def score(conn, ledger, client, candidates: list[dict], context_for, policy: dict | None,
          as_of, log=print, prompt_version: str = jev.PROMPT_VERSION,
          judge: str = JUDGE, budget_s: float | None = None,
          scores: dict | None = None) -> int | None:
    """Score every eligible candidate with Jev and store each answer. Never raises.

    Called with no transaction open. A candidate that already has an answer from this
    model and prompt version is not asked again.

    Args:
        conn, ledger: where judgments are stored.
        client: has `.model` and `.score(state) -> jev.Answer`; None turns scoring off.
        candidates: stored candidates (with candidate_id), in position order.
        context_for: candidate -> the state to send (build_context).
        policy: the active cascade policy, or None.
        as_of: the time no fact in the contexts is newer than.
        judge: the judge's name as stored ('jev', or 'llm' for a local model).
        budget_s: time for all candidates of this failure (default twice a Jev call).
        scores: when a dict is given, it is filled with {candidate_id: score or None} of
            every eligible candidate that has an answer (promotion.gate reads it).
        prompt_version: stored with each judgment; a state that carries graph facts has
            its own (jev.GRAPH_PROMPT_VERSION), so the two are never mixed in one rate.

    Returns:
        The candidate_id Jev would have chosen (the first accepted, in position order),
        or None: nothing accepted, no thresholds, or no usable answer.
    """
    if client is None:
        return None
    suggestion = None
    deadline = time.monotonic() + (budget_s or 2 * config.JEV_TIMEOUT_S)
    try:
        for c in candidates:
            if not c["eligible"]:
                continue
            seen = ledger.get_judgment(conn, c["candidate_id"], judge, client.model,
                                       prompt_version)
            if seen is None:
                if time.monotonic() > deadline:
                    log(f"{judge}: out of time; the remaining candidates are not scored")
                    break
                state = context_for(c)
                bad = jev.unsafe_strings(state)
                if bad:
                    # Not sent. The stored context names the fields, not their content.
                    answer, state = jev.Answer(jev.ERROR), {"not_sent": sorted(bad)}
                else:
                    try:
                        answer = client.score(state)
                    except Exception:      # noqa: BLE001 - a judge never breaks a judgment
                        answer = jev.Answer(jev.ERROR)
                ledger.store_judgment(conn, c["candidate_id"], {
                    "judge": judge, "judge_version": client.model,
                    "prompt_version": prompt_version,
                    "policy_id": policy["policy_id"] if policy else None,
                    "score": answer.score if answer.status == jev.OK else None,
                    "status": answer.status, "context": state, "context_as_of": as_of,
                    "input_tokens": answer.input_tokens, "output_tokens": answer.output_tokens,
                    "latency_ms": answer.latency_ms})
                seen = {"status": answer.status,
                        "score": answer.score if answer.status == jev.OK else None}
                log(f"{judge} (shadow): candidate {c['position']} {c['kind']} -> "
                    f"{seen['score'] if seen['score'] is not None else seen['status']}")
            if scores is not None:
                scores[c["candidate_id"]] = seen["score"]
            if suggestion is None and band(seen["score"], policy) == "accepted":
                suggestion = c["candidate_id"]
    except Exception as exc:               # noqa: BLE001
        log(f"{judge} (shadow): scoring stopped, the rule's answer stands - {type(exc).__name__}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
    return suggestion
