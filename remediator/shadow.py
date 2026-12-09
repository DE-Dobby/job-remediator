"""Shadow scoring: ask Jev about every eligible candidate and store what it said.

The decision does not read any of it. In shadow mode the rule decides exactly as it
does without a model; the stored scores are what thresholds are later tuned on
(docs/ontology.md, sections 6 and 7).

    build_context(...)   the allow-listed facts about one failure and one candidate
    band(score, policy)  accepted / rejected / ambiguous, once a policy has thresholds
    score(...)           one Jev call per eligible candidate, stored; never raises

What may be sent is decided in build_context and nowhere else: categories, signal keys
from the fixed vocabulary, counts, and the candidate's own knob. No log line, no
message, no configuration value, no job, table, pod or host name. A job is "job A".
"""
from __future__ import annotations

import time

from remediator import config, jev

UNKNOWN = "unknown"
JUDGE = "jev"


def build_context(*, run, cls: dict, provenance: str | None, signal_keys: list[str],
                  max_tries: int, asis_retries: int, asis_cap: int, history: dict | None,
                  group: dict | None, rerun: dict | None, window_s: int,
                  candidate: dict) -> dict:
    """Build the state Jev is asked about, from an allow-list.

    A fact that cannot be known is written as 'unknown', never left out and never
    assumed to be fine.

    Args:
        run: the failed attempt (only its attempt number, job type and job kind are used).
        cls: the classification (only error_code and failure_mode are used).
        provenance: 'reproduced' or 'by_name' for the error type's rule.
        signal_keys: the failure's fixed-vocabulary signal keys.
        history: ledger.history_counts() output, or None if it could not be read.
        group: ledger.group_commit_conflict() output, or None for other error types.
        rerun: ledger.rerun_safety() output, or None if it could not be read.
        window_s: the grouping window behind `group`.
        candidate: the candidate being scored.
    """
    if group is None:
        same_table = UNKNOWN
    else:
        same_table = {"targets_declared": bool(group["declared"]), "window_s": window_s,
                      "other_failures": group["others"] if group["declared"] else UNKNOWN,
                      "other_writers": group["writers"] if group["declared"] else UNKNOWN}
    return {
        "failure": {"job": "job A", "job_type": run.job_type, "job_kind": run.job_kind,
                    "attempt": run.attempt, "max_attempts": max_tries},
        "error_type": {"error_code": cls["error_code"],
                       "failure_mode": cls.get("failure_mode") or UNKNOWN,
                       "rule_provenance": provenance or UNKNOWN},
        "signals": sorted(signal_keys),
        "this_run": {"earlier_attempts": run.attempt - 1, "as_is_reruns": asis_retries,
                     "as_is_cap": asis_cap},
        "this_job": UNKNOWN if history is None else {"window_days": 30, "outcomes": history},
        "same_table": same_table,
        "upstream": UNKNOWN,
        "rerun": ({"outputs_declared": UNKNOWN, "rerun_safe": UNKNOWN} if rerun is None else
                  {"outputs_declared": bool(rerun["declared"]),
                   "rerun_safe": rerun["rerun_safe"]}),
        "candidate": {"kind": candidate["kind"], "target_path": candidate.get("target_path"),
                      "from": candidate.get("from_value"), "to": candidate.get("to_value"),
                      "delay_s": candidate.get("delay_s")},
    }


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
          as_of, log=print) -> int | None:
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

    Returns:
        The candidate_id Jev would have chosen (the first accepted, in position order),
        or None: nothing accepted, no thresholds, or no usable answer.
    """
    if client is None:
        return None
    suggestion = None
    deadline = time.monotonic() + 2 * config.JEV_TIMEOUT_S
    try:
        for c in candidates:
            if not c["eligible"]:
                continue
            seen = ledger.get_judgment(conn, c["candidate_id"], JUDGE, client.model,
                                       jev.PROMPT_VERSION)
            if seen is None:
                if time.monotonic() > deadline:
                    log("jev: out of time; the remaining candidates are not scored")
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
                    "judge": JUDGE, "judge_version": client.model,
                    "prompt_version": jev.PROMPT_VERSION,
                    "policy_id": policy["policy_id"] if policy else None,
                    "score": answer.score if answer.status == jev.OK else None,
                    "status": answer.status, "context": state, "context_as_of": as_of,
                    "input_tokens": answer.input_tokens, "output_tokens": answer.output_tokens,
                    "latency_ms": answer.latency_ms})
                seen = {"status": answer.status,
                        "score": answer.score if answer.status == jev.OK else None}
                log(f"jev (shadow): candidate {c['position']} {c['kind']} -> "
                    f"{seen['score'] if seen['score'] is not None else seen['status']}")
            if suggestion is None and band(seen["score"], policy) == "accepted":
                suggestion = c["candidate_id"]
    except Exception as exc:               # noqa: BLE001
        log(f"jev (shadow): scoring stopped, the rule's answer stands - {type(exc).__name__}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
    return suggestion
