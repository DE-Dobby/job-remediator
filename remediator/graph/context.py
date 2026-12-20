"""What a judgment learns from the graph, and what a model may be told of it.

    judgment_context(...)   write the failure's lineage, ask Q1-Q6, group an outage
    caution(ctx, cls)       the one place the graph can stop a re-run (Q2)
    facts(ctx, kind)        the allow-listed facts for a model, as categories and counts

The guardrails of docs/ontology.md, 6.6 hold here: the graph adds caution (an upstream
that failed turns a re-run into an escalation) and context (a group, a track record). It
never adds an action and never turns an escalation into a re-run. Everything is read as
of the judgment's time.
"""
from __future__ import annotations

from remediator import config, rules
from remediator import learn, ledger
from remediator.graph import exceptions, lineage, queries
from remediator.ledger import RESULTS

# Which error types say a resource is down, per kind of resource. A catalog and an
# out-of-memory failure that both reached the same catalog are not one incident.
INFRA_ERRORS = {
    "catalog": ("catalog_unavailable", "auth_expired", "network_transient"),
    "object_store": ("s3_slowdown", "s3_throttle", "auth_expired", "network_transient"),
    "k8s_node": ("pod_evicted", "executor_lost", "shuffle_fetch", "disk_space"),
}


def says_down(infra: dict, error_code: str) -> bool:
    """True when other jobs fail the same way on this resource and the error type is one
    that says that kind of resource is down (INFRA_ERRORS)."""
    return bool(infra["same_error_jobs"]) and error_code in INFRA_ERRORS.get(infra["kind"], ())


def judgment_context(conn, *, run, ids, ev: dict, failure_id: int, cls: dict, as_of,
                     env: str, log=print) -> dict:
    """Record the failure's lineage and ask the six questions, as of `as_of`.

    Each step that fails is logged and left out; the others still run.

    Returns:
        {"recorded": counts, "q1".."q6": answers (None where not asked or failed),
         "infra_group": the incident an outage was put in, or None}
    """
    ctx: dict = {"recorded": {}, "q1": None, "q2": None, "q3": None, "q4": None,
                 "q5": None, "q6": None, "infra_group": None, "error_code": cls["error_code"]}

    def step(name, fn):
        try:
            return fn()
        except Exception as exc:           # noqa: BLE001 - the graph never stops a judgment
            log(f"graph: {name} skipped - {type(exc).__name__}: {exc}")
            try:
                conn.rollback()
            except Exception:              # noqa: BLE001
                pass
            return None

    ctx["recorded"]["failure"] = step("lineage", lambda: lineage.record_failure(
        conn, failure_id=failure_id, job_id=ids.job_id, ev=ev, as_of=as_of))
    ctx["recorded"]["scheduler"] = step("dependencies", lambda: lineage.record_dependencies(
        conn, run=run, ids=ids, as_of=as_of, at=lineage.failure_time(conn, failure_id, as_of)))
    if cls["error_code"] == "commit_conflict":
        ctx["q1"] = step("q1", lambda: queries.q1_same_table_conflicts(
            conn, failure_id, as_of, config.INCIDENT_WINDOW_S))
    ctx["q2"] = step("q2", lambda: queries.q2_upstream(conn, failure_id, as_of))
    ctx["q3"] = step("q3", lambda: queries.q3_shared_infra(
        conn, failure_id, as_of, config.INFRA_WINDOW_S))
    for infra in ctx["q3"] or []:
        if says_down(infra, cls["error_code"]) and ctx["infra_group"] is None:
            ctx["infra_group"] = step("infra incident", lambda i=infra: queries.group_by_infra(
                conn, failure_id, as_of, config.window_for(i.get("kind")), i))
            if ctx["infra_group"] and ctx["infra_group"]["incident_id"]:
                ctx["infra_group"]["infra"] = infra
            else:
                ctx["infra_group"] = None
    ctx["exceptions"] = step("exceptions", lambda: exceptions.link_failure(
        conn, failure_id, as_of, getattr(run, "job_type", "spark")))
    ctx["new_error"] = step("new error", lambda: learn.record_new(conn, failure_id, as_of))
    ctx["reviewed_fix"] = step("reviewed fix", lambda: ledger.reviewed_fix(
        conn, failure_id, as_of, env))
    ctx["q4"] = step("q4", lambda: queries.q4_track_record(conn, failure_id, as_of, env))
    ctx["q5"] = step("q5", lambda: queries.q5_incidents(conn, failure_id))
    ctx["q6"] = step("q6", lambda: queries.q6_similar(conn, failure_id, as_of))
    if cls["error_code"] in config.UPSTREAM_ERRORS and ctx["q2"]:
        step("propagation", lambda: record_propagation(conn, failure_id, ctx["q2"], as_of))
    return ctx


def record_propagation(conn, failure_id: int, q2: dict, as_of) -> int:
    """Store `propagated_from` for each upstream run that is not known to have succeeded:
    a hypothesis with a confidence, never a fact (docs/ontology.md, 2: Cause).

    The confidence is 0.9 for an upstream run that failed and 0.5 for one that is late or
    not there: placeholders that only order the two.
    """
    n = 0
    with conn.cursor() as cur:
        for u in q2["upstream"]:
            if u["state"] == "succeeded":
                continue
            cur.execute("""
                INSERT INTO failure_propagation (failure_id, upstream_job_id, upstream_job_run_id,
                    upstream_failure_id, upstream_state, via, confidence, observed_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING 1""",
                        (failure_id, u["job_id"], u["job_run_id"], u["failure_id"], u["state"],
                         u["via"],
                         0.9 if u["state"] == "failed" else 0.5, as_of))
            n += cur.fetchone() is not None
    conn.commit()
    return n


def caution(ctx: dict, cls: dict) -> str | None:
    """Return the reason to escalate instead of re-running, or None.

    Only Q2 can say so, and only for an error type that is about where the data comes
    from (config.UPSTREAM_ERRORS): when an upstream run for the same input has failed and
    nobody is retrying it, re-running this job cannot produce what it is missing. An
    upstream that is late or still running changes nothing here (the rule for the error
    type already waits); the caller only notes it.
    """
    q2 = (ctx or {}).get("q2")
    if cls["error_code"] not in config.UPSTREAM_ERRORS or not q2:
        return None
    failed = [u for u in q2["upstream"] if u["state"] == "failed"]
    if not failed:
        return None
    u = failed[0]
    return (f"{cls['error_code']}: the upstream job {u['job']} failed for the same "
            f"{'run' if u['via'] == 'dag' else 'data interval'} (failure {u['failure_id']}); "
            f"re-running this job cannot produce its input")


def wait_instead(ctx: dict | None, cls: dict, seed: str) -> tuple[int, str] | None:
    """Return (delay_s, why) when an immediate as-is re-run should wait, else None.

    Two things say the cause is shared and not yet gone: the failure is one of an
    infrastructure incident (other jobs failing the same way on a catalog, object store or
    node it also used: Q3), or the upstream run it reads from is late or still running
    (Q2, for an error type about the input). Re-running at once would only add load to
    something that is down or fail for want of data that is not there; waiting is the
    cautious form of the same re-run, so it needs no new check.

    The delay is REMEDIATOR_GRAPH_WAIT_S plus 0..REMEDIATOR_GRAPH_WAIT_JITTER_S fixed by
    `seed` (the failure's identity), so judging it again gives the same number.
    """
    why = None
    group = (ctx or {}).get("infra_group")
    if group and group.get("incident_id"):
        infra = group.get("infra") or {}
        why = (f"{infra.get('kind', 'a shared resource')} {infra.get('name', '')} is failing for "
               f"{infra.get('same_error_jobs', group['members'] - 1)} other job(s) (incident "
               f"{group['incident_id']}): waiting for it instead of re-running at once")
    else:
        pending = wait_note(ctx, cls)
        if pending:
            why = f"{pending}: waiting for it instead of re-running at once"
    if not why:
        return None
    return rules.jittered_delay(config.GRAPH_WAIT_S, config.GRAPH_WAIT_JITTER_S, seed), why


def wait_note(ctx: dict, cls: dict) -> str | None:
    """Return a note when the upstream run is late or still running, else None."""
    q2 = (ctx or {}).get("q2")
    if cls["error_code"] not in config.UPSTREAM_ERRORS or not q2:
        return None
    pending = [u for u in q2["upstream"] if u["state"] in ("running", "missing")]
    if not pending or any(u["state"] == "failed" for u in q2["upstream"]):
        return None
    u = pending[0]
    what = "has no run for this interval yet" if u["state"] == "missing" else "is still running"
    return f"upstream job {u['job']} {what}: its output is not there yet, so this job waits"


# ---------------------------------------------------------------- asking and saying

def ask(conn, failure_id: int, as_of) -> dict:
    """Ask Q1-Q6 about one failure as of `as_of`."""
    return {"q1": queries.q1_same_table_conflicts(conn, failure_id, as_of, config.INCIDENT_WINDOW_S),
            "q2": queries.q2_upstream(conn, failure_id, as_of),
            "q3": queries.q3_shared_infra(conn, failure_id, as_of, config.INFRA_WINDOW_S),
            "q4": queries.q4_track_record(conn, failure_id, as_of, config.ENV),
            "q5": queries.q5_incidents(conn, failure_id),
            "q6": queries.q6_similar(conn, failure_id, as_of)}


def describe(name: str, answers: dict, code: str = "") -> str:
    """Say an answer in one line, for the console and the page."""
    v = answers.get(name)
    if v is None:
        return "not asked"
    if name == "q1":
        return (f"{v['writers']} other writer(s) of a table it writes lost a commit in the "
                f"last {config.INCIDENT_WINDOW_S}s: " + ", ".join(f["job"] for f in v["failures"])
                if v["failures"] else "no other writer of its tables lost a commit just before")
    if name == "q2":
        if not v["upstream"]:
            return "no upstream known"
        return "; ".join(f"{u['job']} ({u['via']}): {u['state']}" for u in v["upstream"])
    if name == "q3":
        hit = [f"{i['kind']} {i['name']}: {i['same_error_jobs']} other job(s) failing the same way "
               f"({i['users_known']} known users)" for i in v
               if says_down(i, code)]
        return "; ".join(hit) or "no shared resource is failing for other jobs"
    if name == "q4":
        parts = []
        for scope in ("job", "neighbours", "overall"):
            for action, c in sorted(v[scope].items()):
                parts.append(f"{scope} {action}: {c['succeeded']} ok, "
                             f"{c['failed_same'] + c['failed_other']} failed")
        return "; ".join(parts) or f"nothing observed yet ({v['neighbour_jobs']} neighbour job(s))"
    if name == "q5":
        return "; ".join(f"incident {i['incident_id']} ({i['error_code']}, {i['members']} failures)"
                         for i in v) or "not in an incident"
    if name == "q6":
        s = v["similar"]
        return (f"{len(s)} earlier failure(s) with the same {len(v['signature'])} signals: "
                + ", ".join(f"{x['job']}→{x['action'] or '?'}/{x['outcome'] or 'pending'}"
                            for x in s[:4])) if s else "no earlier failure with the same signals"
    return str(v)


# ---------------------------------------------------------------- what a model may be told

def _count(n: int) -> str:
    return "none" if n == 0 else "1" if n == 1 else "2_to_3" if n <= 3 else "more_than_3"


def _record(counts: dict | None) -> str:
    done = (counts or {}).get("succeeded", 0)
    tried = done + (counts or {}).get("failed_same", 0) + (counts or {}).get("failed_other", 0)
    if not tried:
        return "never tried"
    return f"completed {done} of {tried} times" if done else f"failed again {tried} of {tried} times"


def facts(ctx: dict | None, kind: str) -> dict | None:
    """Return what the graph says, as an allow-listed state fragment for one candidate.

    Only categories and counts written here: no name of a job, table, host or node, no id,
    no time. A question that could not be asked says 'unknown', never 'none'.

    Args:
        ctx: judgment_context() output, or None when the graph was off or failed.
        kind: the candidate's kind ('adjust', 'retry', 'retry_after'), to pick its record.

    Returns:
        A dict for state['graph'], or None without a context.
    """
    if not ctx:
        return None
    q1, q2, q3, q4, q6 = (ctx.get(k) for k in ("q1", "q2", "q3", "q4", "q6"))
    if ctx.get("error_code") != "commit_conflict":
        writers = "not applicable"
    elif q1 is None or not q1["known_targets"]:
        writers = "unknown"
    else:
        writers = _count(len(q1["failures"]))
    if q2 is None:
        upstream = "unknown"
    elif not q2["upstream"]:
        upstream = "none known"
    else:
        upstream = {"failed": "failed", "running": "still running", "missing": "no run yet",
                    "succeeded": "succeeded"}[q2["worst"]]
    if q3 is None:
        infra, wide = "unknown", "unknown"
    else:
        code = ctx.get("error_code") or ""
        down = [i for i in q3 if says_down(i, code)]
        infra = "+".join(sorted({i["kind"] for i in down})) or "none"
        wide = "yes" if any(i["same_error_jobs"] + 1 >= config.INFRA_MIN_JOBS for i in down) else "no"
    if q6 is None:
        similar, similar_record = "unknown", "unknown"
    else:
        same = {}
        for s in q6["similar"]:
            if s["action"] == kind and s["outcome"] in RESULTS:
                same[s["outcome"]] = same.get(s["outcome"], 0) + 1
        similar, similar_record = _count(len(q6["similar"])), _record(same)
    if q4 is None:
        near = "unknown"
    elif not q4["neighbour_jobs"]:
        near = "no neighbour jobs known"
    else:
        near = _record(q4["neighbours"].get(kind))
    return {"other_writers_of_same_table_failed_just_before": writers,
            "upstream_job_for_same_interval": upstream,
            "other_jobs_failing_on_shared_infrastructure": infra,
            "outage_widespread": wide,
            "similar_failures_before": similar,
            "this_kind_of_change_after_similar_failures": similar_record,
            "this_kind_of_change_on_neighbour_jobs_with_this_error": near}
