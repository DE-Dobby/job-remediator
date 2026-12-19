"""`remediator report --days N`: what the remediator saw and did, from the ledger alone.

The first screen to read after switching on `observe`: how well would it do here? Needs only
the ledger (no cluster, no Airflow, no psql).

    failures by error type, and what the rules said
    decisions: re-run or escalate, and which were only observed (nothing was done)
    blocks: failures a rule would have re-run that something stopped, with the reasons
    re-run success rate: of the re-runs whose result is known
    jobs without declared outputs: failed jobs whose re-run safety is unknown (so held)
    what is in force: kept overrides, pauses, re-run claims nobody finished
"""
from __future__ import annotations

import datetime
import json

import psycopg2.extras

from remediator import ledger

RERUNS = ("adjust", "retry", "retry_after")


def _rows(conn, sql: str, *params) -> list[dict]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        rows = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def _since(days: float) -> str:
    return f"clock_timestamp() - ({float(days)}::float8 * interval '1 day')"


def collect(conn, days: float = 7, env: str | None = None) -> dict:
    """Read the report's numbers for the last `days` days.

    Args:
        env: only decisions of this environment ('production' or 'reproduction'); all by
            default.
    """
    since = _since(days)
    e = (env,) * 2
    envq = "(%s::text IS NULL OR o.env = %s)"
    failures = _rows(conn, f"""
        SELECT count(*) AS n, count(DISTINCT f.job_id) AS jobs FROM failures f
        WHERE f.collected_at > {since} AND f.attempt_id IS NOT NULL""")[0]
    decisions = _rows(conn, f"""
        SELECT d.action, (d.mode = 'observe') AS observed, count(*) AS n
        FROM decision d JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq} GROUP BY 1, 2 ORDER BY 1, 2""", *e)
    by_type = _rows(conn, f"""
        SELECT COALESCE(d.error_code, 'unknown') AS error_code,
               count(*) AS n,
               count(*) FILTER (WHERE d.action = 'escalate') AS escalated,
               count(*) FILTER (WHERE d.action <> 'escalate') AS rerun,
               count(*) FILTER (WHERE d.mode = 'observe') AS observed
        FROM decision d JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq} GROUP BY 1 ORDER BY n DESC, 1""", *e)
    # What a rule wanted to re-run and something else stopped: the rule's own answer is
    # kept on the failure row.
    blocks = _rows(conn, f"""
        SELECT regexp_replace(d.reason, '[0-9]+', 'N', 'g') AS reason,
               COALESCE(d.rerun_refused, '') AS rerun_refused, d.decided_by, count(*) AS n
        FROM decision d JOIN failures f USING (failure_id) JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq}
          AND d.action = 'escalate' AND f.action IN ('adjust', 'retry', 'retry_after')
        GROUP BY 1, 2, 3 ORDER BY n DESC, 1 LIMIT 15""", *e)
    rule_escalations = _rows(conn, f"""
        SELECT count(*) AS n FROM decision d JOIN failures f USING (failure_id)
        JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq} AND d.action = 'escalate'
          AND (f.action IS NULL OR f.action = 'escalate')""", *e)[0]["n"]
    results = _rows(conn, f"""
        SELECT o.status, count(*) AS n FROM decision d JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq} AND d.mode <> 'observe'
          AND d.action IN ('adjust', 'retry', 'retry_after') GROUP BY 1""", *e)
    by_status = {r["status"]: r["n"] for r in results}
    known = sum(by_status.get(s, 0) for s in ledger.RESULTS)
    undeclared = _rows(conn, f"""
        SELECT j.scheduler, j.workflow_id, j.task_id, count(*) AS failures,
               max(f.collected_at) AS last_failure
        FROM failures f JOIN job j ON j.job_id = f.job_id
        WHERE f.collected_at > {since}
          AND NOT EXISTS (SELECT 1 FROM job_output w
                          WHERE w.job_id = j.job_id AND w.valid_to IS NULL)
        GROUP BY 1, 2, 3 ORDER BY failures DESC, 2, 3""")
    held = _rows(conn, f"""
        SELECT count(*) AS n FROM decision d JOIN outcome o USING (decision_id)
        WHERE d.decided_at > {since} AND {envq} AND d.rerun_refused IS NOT NULL""", *e)[0]["n"]
    claims = _rows(conn, """
        SELECT c.claim_id, c.decision_id, c.via, c.claimed_by, c.claimed_at
        FROM rerun_claim c WHERE c.state = 'claimed' AND c.claimed_at < now() - interval '10 minutes'
        ORDER BY c.claim_id""")
    return {
        "days": days, "env": env,
        "failures": failures["n"], "jobs": failures["jobs"],
        "decisions": decisions, "by_error_type": by_type,
        "blocks": blocks, "escalated_by_rule": rule_escalations, "held_for_safety": held,
        "rerun_results": {"succeeded": by_status.get("succeeded", 0),
                          "failed_same": by_status.get("failed_same", 0),
                          "failed_other": by_status.get("failed_other", 0),
                          "not_yet_known": sum(n for s, n in by_status.items()
                                               if s not in ledger.RESULTS),
                          "success_rate": (round(by_status.get("succeeded", 0) / known, 3)
                                           if known else None)},
        "jobs_without_declared_outputs": undeclared,
        "overrides": ledger.kept_overrides(conn),
        "pauses": ledger.list_pauses(conn, since_days=days),
        "unfinished_claims": claims,
    }


def _plain(v):
    return v.isoformat() if isinstance(v, (datetime.datetime, datetime.date)) else v


def to_json(data: dict) -> str:
    return json.dumps(data, indent=2, default=_plain)


def format_text(data: dict) -> str:
    """The report as plain text."""
    out = []
    add = out.append
    where = f", environment {data['env']}" if data["env"] else ""
    add(f"remediator report: the last {data['days']:g} day(s){where}")
    add("")
    add(f"failures judged: {data['failures']} in {data['jobs']} job(s)")
    dec = data["decisions"]
    if not dec:
        add("decisions: none yet. Start with REMEDIATOR_POLICY=observe and run something that "
            "fails (docs/quickstart.md).")
    else:
        add("decisions (O = only observed: nothing was done):")
        for d in dec:
            add(f"  {d['action']:<12} {d['n']:>5}{'  O' if d['observed'] else ''}")
    if data["by_error_type"]:
        add("")
        add("by error type:")
        add(f"  {'error type':<28} {'failures':>8} {'re-run':>7} {'escalated':>9} {'observed':>8}")
        for r in data["by_error_type"]:
            add(f"  {r['error_code']:<28} {r['n']:>8} {r['rerun']:>7} {r['escalated']:>9} "
                f"{r['observed']:>8}")
    add("")
    add("blocks (a rule would have re-run it, something stopped it):")
    if data["blocks"]:
        for b in data["blocks"]:
            tag = f" [{b['rerun_refused']}]" if b["rerun_refused"] else ""
            by = f" (by {b['decided_by']})" if b["decided_by"] != "rule" else ""
            add(f"  {b['n']:>4}  {b['reason'][:150]}{tag}{by}")
    else:
        add("  none")
    add(f"  {data['escalated_by_rule']} failure(s) the rules themselves hand to a person; "
        f"{data['held_for_safety']} held because the re-run was not declared safe")
    r = data["rerun_results"]
    add("")
    if r["success_rate"] is None:
        add("re-run success rate: not known yet (no re-run with a result in this window"
            + (f"; {r['not_yet_known']} still pending" if r["not_yet_known"] else "") + ")")
    else:
        add(f"re-run success rate: {r['success_rate']:.0%} "
            f"({r['succeeded']} succeeded, {r['failed_same']} failed the same way, "
            f"{r['failed_other']} failed another way; {r['not_yet_known']} not known yet)")
    add("")
    add("jobs that failed and have no declared outputs (their re-run is held; "
        "config/job_outputs.yaml):")
    if data["jobs_without_declared_outputs"]:
        for j in data["jobs_without_declared_outputs"]:
            add(f"  {j['workflow_id'] or '-'}.{j['task_id']}  ({j['scheduler']}): "
                f"{j['failures']} failure(s)")
    else:
        add("  none")
    add("")
    add("in force:")
    ov = data["overrides"]
    add(f"  {len(ov)} kept override(s)" + ("" if not ov else ":"))
    for o in ov[:10]:
        add(f"    {o['workflow_id'] or '-'}.{o['task_id']} {o['target_path']}: "
            f"{o['original_value']} -> {o['value']}{' (expired)' if o['expired'] else ''}"
            f"{' (held)' if o['held'] else ''}")
    active = [p for p in data["pauses"] if p["resumed_at"] is None]
    ended = len(data["pauses"]) - len(active)
    add(f"  {len(active)} active pause(s)" + (f", {ended} ended in the window" if ended else ""))
    for p in active:
        scope = "global" if p["scope"] == "global" else f"{p['scope']} {p['target']}"
        add(f"    {scope} ({p['source']}) since {p['paused_at']:%Y-%m-%d %H:%M}Z"
            + (f": {p['reason']}" if p["reason"] else ""))
    if data["unfinished_claims"]:
        add(f"  {len(data['unfinished_claims'])} re-run claim(s) never finished (a worker died "
            f"mid-re-run; clear the task by hand, docs/rerun-guarantee.md):")
        for c in data["unfinished_claims"]:
            add(f"    decision {c['decision_id']} by {c['via']} on {c['claimed_by']}")
    return "\n".join(out)
