"""The six questions of docs/ontology.md, section 1, as SQL over the ledger.

    q1_same_table_conflicts   did other writers of a table this job writes lose commits just before?
    q2_upstream               does this failure follow from an upstream run that is late or failed?
    q3_shared_infra           is a catalog, object store or node failing for other jobs?
    q4_track_record           what followed each action for this error type: here, nearby, anywhere?
    q5_incidents              was this failure already put in a group?
    q6_similar                which earlier failures look like this one?

Each takes the failure's id and `as_of`, the time of the judgment, and reads only the past
of the failure: failures that happened at or before it and had been collected by `as_of`,
edges observed by `as_of`, decisions made and outcomes observed by `as_of`. Asked again
later for the same failure and the same `as_of` they give the same answer, whatever was
learned since. All are reads; the one function that writes is group_by_infra.

Names (jobs, tables, hosts) are returned for humans and reports. What a model may be told
is decided in context.facts, never here.
"""
from __future__ import annotations

from remediator.ledger import RESULTS

_INCIDENT_LOCK = 4244        # advisory lock namespace of group_by_infra


def _t(alias: str) -> str:
    """When a failure happened: its own time, else when it was collected."""
    return f"COALESCE({alias}.failed_at, {alias}.collected_at)"


def _edge(alias: str, at: str, observed: str) -> str:
    """The condition that an edge row was true at `at` and known by `observed`."""
    return (f"{alias}.valid_from <= {at} AND ({alias}.valid_to IS NULL OR {alias}.valid_to > {at})"
            f" AND ({alias}.observed_at IS NULL OR {alias}.observed_at <= {observed})")


def _all(conn, sql: str, params: tuple) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    conn.commit()
    return rows


# ---------------------------------------------------------------- Q1

def q1_same_table_conflicts(conn, failure_id: int, as_of, window_s: int) -> dict:
    """Q1: did other jobs that write the same table fail with a commit conflict just before?

    Failure -> Job -writes-> Dataset <-writes- Job <- earlier Failure.

    Returns:
        {"known_targets": the job has write targets from any source, "failures": [{failure_id,
         job_id, job, dataset, failed_at}], "writers": distinct other jobs}
    """
    targets = _all(conn, f"""
        SELECT count(*) FROM failures f
        JOIN job_output w ON w.job_id = f.job_id AND {_edge('w', _t('f'), '%s')}
        WHERE f.failure_id = %s""", (as_of, failure_id))[0][0]
    rows = _all(conn, f"""
        SELECT o.failure_id, o.job_id, j.job_name, ds.identifier, {_t('o')}
        FROM failures f
        JOIN job_output w1 ON w1.job_id = f.job_id AND {_edge('w1', _t('f'), '%s')}
        JOIN job_output w2 ON w2.dataset_id = w1.dataset_id AND w2.job_id <> f.job_id
        JOIN failures o    ON o.job_id = w2.job_id AND o.failure_id <> f.failure_id
                          AND o.error_code = 'commit_conflict'
                          AND {_t('o')} >  {_t('f')} - make_interval(secs => %s)
                          AND {_t('o')} <= {_t('f')}
                          AND o.collected_at <= %s
                          AND {_edge('w2', _t('o'), '%s')}
        JOIN dataset ds ON ds.dataset_id = w1.dataset_id
        JOIN job j      ON j.job_id = o.job_id
        WHERE f.failure_id = %s
        ORDER BY 5, 1""", (as_of, window_s, as_of, as_of, failure_id))
    seen: dict[int, dict] = {}
    for fid, job_id, job, dataset, at in rows:
        seen.setdefault(fid, {"failure_id": fid, "job_id": job_id, "job": job,
                              "dataset": dataset, "failed_at": at})
    out = list(seen.values())
    return {"known_targets": targets > 0, "failures": out,
            "writers": len({r["job_id"] for r in out})}


# ---------------------------------------------------------------- Q2

def _run_state(conn, job_run_id: int | None, as_of) -> tuple[str, int | None]:
    """Say where an upstream run stood at `as_of`: succeeded, failed, running, or missing.

    'failed' is a run whose newest attempt failed and was not sent to run again (the
    decision escalated, or there is none yet); a failed attempt that is being re-run is
    still 'running'. A run with no record at all is 'missing'.
    """
    if job_run_id is None:
        return "missing", None
    rows = _all(conn, """
        SELECT a.state, a.ended_at, f.failure_id, d.action
        FROM attempt a
        LEFT JOIN failures f ON f.attempt_id = a.attempt_id AND f.collected_at <= %s
        LEFT JOIN decision d ON d.failure_id = f.failure_id AND d.decided_at <= %s
        WHERE a.job_run_id = %s
        ORDER BY a.try_number DESC, a.attempt_id DESC LIMIT 1""", (as_of, as_of, job_run_id))
    if not rows:
        return "running", None
    state, ended, failure_id, action = rows[0]
    if state == "COMPLETED" and ended is not None and ended <= as_of:
        return "succeeded", None
    if state == "FAILED" and failure_id and (action is None or action == "escalate"):
        return "failed", failure_id
    return "running", None


def q2_upstream(conn, failure_id: int, as_of) -> dict:
    """Q2: does this failure follow from an upstream run that is late or failed?

    Two ways to find an upstream job: the scheduler says the task waits for it (`depends_on`
    from a DAG or an Asset; its run is the one with the same run id), or this job reads a
    dataset the other job writes (its run is the one for the same data interval, which
    needs the interval on this run). A dataset overlap without an interval is a hint that
    cannot be checked, so it is not reported.

    Returns:
        {"upstream": [{job_id, job, via ('dag' | 'dataset'), dataset, state ('succeeded' |
         'failed' | 'running' | 'missing'), job_run_id, failure_id}], "worst": the worst state
         among them or None}
    """
    base = f"""
        FROM failures f
        JOIN job_run r ON r.job_run_id = f.job_run_id"""
    dag = _all(conn, f"""
        SELECT up.job_id, up.job_name, 'dag', NULL::text, ur.job_run_id
        {base}
        JOIN job_dependency d ON d.job_id = f.job_id AND d.source IN ('dag', 'asset')
                             AND {_edge('d', _t('f'), '%s')}
        JOIN job up ON up.job_id = d.upstream_job_id
        LEFT JOIN job_run ur ON ur.job_id = up.job_id AND ur.map_index = -1
                            AND (ur.external_run_id = r.external_run_id
                                 OR (d.source = 'asset' AND r.interval_start IS NOT NULL
                                     AND ur.interval_start = r.interval_start))
        WHERE f.failure_id = %s""", (as_of, failure_id))
    data = _all(conn, f"""
        SELECT up.job_id, up.job_name, 'dataset', ds.identifier, ur.job_run_id
        {base}
        JOIN job_input i ON i.job_id = f.job_id AND {_edge('i', _t('f'), '%s')}
        JOIN job_output w ON w.dataset_id = i.dataset_id AND w.job_id <> f.job_id
                         AND {_edge('w', _t('f'), '%s')}
        JOIN job up ON up.job_id = w.job_id
        JOIN dataset ds ON ds.dataset_id = i.dataset_id
        LEFT JOIN job_run ur ON ur.job_id = up.job_id AND ur.map_index = -1
                            AND ur.interval_start = r.interval_start
                            AND ur.interval_end IS NOT DISTINCT FROM r.interval_end
        WHERE f.failure_id = %s AND r.interval_start IS NOT NULL""", (as_of, as_of, failure_id))
    out, seen = [], set()
    for job_id, job, via, dataset, run_id in dag + data:
        if (job_id, run_id, via) in seen:
            continue
        seen.add((job_id, run_id, via))
        state, upstream_failure = _run_state(conn, run_id, as_of)
        out.append({"job_id": job_id, "job": job, "via": via, "dataset": dataset,
                    "state": state, "job_run_id": run_id, "failure_id": upstream_failure})
    order = ("failed", "running", "missing", "succeeded")
    worst = min((u["state"] for u in out), key=order.index, default=None)
    return {"upstream": out, "worst": worst}


# ---------------------------------------------------------------- Q3

def q3_shared_infra(conn, failure_id: int, as_of, window_s: int) -> list[dict]:
    """Q3: is a catalog, object store or node failing for other jobs that use it?

    For every resource this failure's attempt reached: the other jobs whose attempts also
    reached it and failed inside the window before this failure, and how many jobs are
    known to use the resource at all.

    Returns:
        [{infra_id, kind, name, same_error_jobs, any_error_jobs, users_known}], where the
        two job counts do not include this failure's own job.
    """
    rows = _all(conn, f"""
        SELECT i.infra_id, i.kind, i.name,
               count(DISTINCT o.job_id) FILTER (WHERE o.error_code = f.error_code),
               count(DISTINCT o.job_id)
        FROM failures f
        JOIN attempt_infra ai ON ai.attempt_id = f.attempt_id AND ai.observed_at <= %s
        JOIN infra i ON i.infra_id = ai.infra_id
        LEFT JOIN attempt_infra ao ON ao.infra_id = ai.infra_id AND ao.observed_at <= %s
        LEFT JOIN failures o ON o.attempt_id = ao.attempt_id AND o.failure_id <> f.failure_id
                            AND o.job_id IS DISTINCT FROM f.job_id
                            AND {_t('o')} >  {_t('f')} - make_interval(secs => %s)
                            AND {_t('o')} <= {_t('f')} AND o.collected_at <= %s
        WHERE f.failure_id = %s
        GROUP BY i.infra_id, i.kind, i.name ORDER BY i.kind, i.name""",
                (as_of, as_of, window_s, as_of, failure_id))
    out = []
    for infra_id, kind, name, same, anyerr in rows:
        users = _all(conn, """
            SELECT count(DISTINCT job_id) FROM (
              SELECT a.job_run_id AS r, jr.job_id FROM attempt_infra ai
                JOIN attempt a ON a.attempt_id = ai.attempt_id
                JOIN job_run jr ON jr.job_run_id = a.job_run_id
                WHERE ai.infra_id = %s AND ai.observed_at <= %s
              UNION
              SELECT NULL, w.job_id FROM dataset_infra di
                JOIN job_output w ON w.dataset_id = di.dataset_id
                WHERE di.infra_id = %s AND di.observed_at <= %s
              UNION
              SELECT NULL, i.job_id FROM dataset_infra di
                JOIN job_input i ON i.dataset_id = di.dataset_id
                WHERE di.infra_id = %s AND di.observed_at <= %s) u""",
                     (infra_id, as_of, infra_id, as_of, infra_id, as_of))[0][0]
        out.append({"infra_id": infra_id, "kind": kind, "name": name, "same_error_jobs": same,
                    "any_error_jobs": anyerr, "users_known": users})
    return out


def group_by_infra(conn, failure_id: int, as_of, window_s: int, infra: dict) -> dict:
    """Put a failure and the earlier failures of other jobs with the same error type on the
    same resource into one suspected incident (the open one a member already belongs to,
    else a new one), so an outage is one alert.

    The key of the incident is 'infra:<kind>:<name>'. Like group_by_resource: a failure
    with nothing earlier stays alone (its own alert is the first word), and nobody who
    joins or opens the incident alerts again. The group is a guess; its confidence is the
    placeholder 1 - 1/members. It changes no decision.

    Returns:
        {"resource_key", "others", "incident_id", "members", "confidence", "alert": False}
    """
    key = f"infra:{infra['kind']}:{infra['name']}"
    out = {"resource_key": key, "others": 0, "incident_id": None, "members": 0,
           "confidence": None, "alert": False}
    with conn.cursor() as cur:
        cur.execute("SELECT error_code, job_id, " + _t("failures") +
                    " FROM failures WHERE failure_id = %s", (failure_id,))
        code, job_id, at = cur.fetchone()
        cur.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                    (_INCIDENT_LOCK, f"{code}|{key}"))
        cur.execute(f"""
            SELECT o.failure_id, o.job_id, {_t('o')}
            FROM failures o JOIN attempt_infra ao ON ao.attempt_id = o.attempt_id
                                                 AND ao.infra_id = %s AND ao.observed_at <= %s
            WHERE o.error_code = %s AND o.failure_id <> %s AND o.job_id IS DISTINCT FROM %s
              AND {_t('o')} > %s - make_interval(secs => %s) AND {_t('o')} <= %s
              AND o.collected_at <= %s
            ORDER BY 3""", (infra["infra_id"], as_of, code, failure_id, job_id, at, window_s,
                            at, as_of))
        earlier = cur.fetchall()
        out["others"] = len(earlier)
        if not earlier:
            conn.commit()
            return out
        cur.execute("""
            SELECT i.incident_id FROM incident i
            WHERE i.error_code = %s AND i.resource_key = %s AND i.closed_at IS NULL
              AND i.status IN ('suspected', 'confirmed')
            ORDER BY i.incident_id DESC LIMIT 1""", (code, key))
        row = cur.fetchone()
        if row:
            incident_id = row[0]
        else:
            cur.execute("""INSERT INTO incident (error_code, resource_key, status, opened_at,
                                                 alerted_at)
                           VALUES (%s,%s,'suspected',%s,%s) RETURNING incident_id""",
                        (code, key, earlier[0][2], earlier[0][2]))
            incident_id = cur.fetchone()[0]
        for fid in [r[0] for r in earlier] + [failure_id]:
            cur.execute("""INSERT INTO incident_member (incident_id, failure_id, method)
                           VALUES (%s,%s,'rule') ON CONFLICT DO NOTHING""", (incident_id, fid))
        cur.execute("SELECT count(*) FROM incident_member WHERE incident_id = %s", (incident_id,))
        size = cur.fetchone()[0]
        confidence = round(1 - 1 / size, 3)
        cur.execute("UPDATE incident SET confidence = %s WHERE incident_id = %s",
                    (confidence, incident_id))
        cur.execute("""UPDATE incident_member SET confidence = %s
                       WHERE incident_id = %s AND confidence IS NULL""", (confidence, incident_id))
        out.update(incident_id=incident_id, members=size, confidence=confidence)
    conn.commit()
    return out


# ---------------------------------------------------------------- Q4

def q4_track_record(conn, failure_id: int, as_of, env: str) -> dict:
    """Q4: what followed each action for this error type: on this job, on its neighbours,
    anywhere?

    Failure -> Decision -> Execution -> Outcome, over the decisions made and the outcomes
    observed by `as_of`. A neighbour is a job that shares a dataset or a resource with
    this one in the graph. Only results count (succeeded, failed_same, failed_other); a
    pending, unobserved, cancelled or not_run outcome is in neither side. Reproduction and
    production are counted apart: only `env` is read.

    Returns:
        {"job" | "neighbours" | "overall": {action: {succeeded, failed_same, failed_other}},
         "neighbour_jobs": how many jobs the neighbours are}
    """
    neighbours = _all(conn, """
        WITH me AS (SELECT job_id, job_run_id FROM failures WHERE failure_id = %s)
        SELECT DISTINCT n.job_id FROM me, LATERAL (
          SELECT o2.job_id FROM job_output o1 JOIN job_output o2 ON o2.dataset_id = o1.dataset_id
            WHERE o1.job_id = me.job_id AND (o1.observed_at IS NULL OR o1.observed_at <= %s)
                  AND (o2.observed_at IS NULL OR o2.observed_at <= %s)
          UNION SELECT i2.job_id FROM job_output o1 JOIN job_input i2 ON i2.dataset_id = o1.dataset_id
            WHERE o1.job_id = me.job_id AND (o1.observed_at IS NULL OR o1.observed_at <= %s)
                  AND i2.observed_at <= %s
          UNION SELECT o2.job_id FROM job_input i1 JOIN job_output o2 ON o2.dataset_id = i1.dataset_id
            WHERE i1.job_id = me.job_id AND i1.observed_at <= %s
                  AND (o2.observed_at IS NULL OR o2.observed_at <= %s)
          UNION SELECT jr.job_id FROM attempt a JOIN attempt_infra x ON x.attempt_id = a.attempt_id
            JOIN attempt_infra y ON y.infra_id = x.infra_id AND y.observed_at <= %s
            JOIN attempt b ON b.attempt_id = y.attempt_id JOIN job_run jr ON jr.job_run_id = b.job_run_id
            WHERE a.job_run_id = me.job_run_id AND x.observed_at <= %s) n
        WHERE n.job_id <> me.job_id""", (failure_id, *([as_of] * 8)))
    near = [r[0] for r in neighbours]
    rows = _all(conn, """
        WITH me AS (SELECT job_id, error_code FROM failures WHERE failure_id = %s)
        SELECT d.action, o.status, df.job_id = me.job_id, df.job_id = ANY(%s::bigint[])
        FROM me JOIN decision d ON d.error_code = me.error_code AND d.decided_at <= %s
        JOIN failures df ON df.failure_id = d.failure_id AND df.failure_id <> %s
        JOIN outcome o ON o.decision_id = d.decision_id AND o.env = %s
                      AND o.status = ANY(%s) AND o.observed_at <= %s""",
                (failure_id, near, as_of, failure_id, env, list(RESULTS), as_of))
    out: dict = {"job": {}, "neighbours": {}, "overall": {}, "neighbour_jobs": len(near)}
    for action, status, mine, nearby in rows:
        for scope, hit in (("job", mine), ("neighbours", nearby), ("overall", True)):
            if hit:
                out[scope].setdefault(action, dict.fromkeys(RESULTS, 0))[status] += 1
    return out


# ---------------------------------------------------------------- Q5

def q5_incidents(conn, failure_id: int) -> list[dict]:
    """Q5: is this failure probably part of a group that was already reported?

    Returns:
        [{incident_id, error_code, status, resource, members, confidence, alerted}]
    """
    return [{"incident_id": i, "error_code": c, "status": s, "resource": r or d,
             "members": n, "confidence": conf, "alerted": al is not None}
            for i, c, s, r, d, n, conf, al in _all(conn, """
        SELECT i.incident_id, i.error_code, i.status, i.resource_key, ds.identifier,
               (SELECT count(*) FROM incident_member x WHERE x.incident_id = i.incident_id),
               i.confidence, i.alerted_at
        FROM incident_member m JOIN incident i ON i.incident_id = m.incident_id
        LEFT JOIN dataset ds ON ds.dataset_id = i.dataset_id
        WHERE m.failure_id = %s ORDER BY i.incident_id""", (failure_id,))]


# ---------------------------------------------------------------- Q6

def q6_similar(conn, failure_id: int, as_of, limit: int = 50) -> dict:
    """Q6: which earlier failures look like this one?

    The same set of signal keys (docs/ontology.md, 2: the sorted keys are a failure's
    signature), failed at or before this one, collected by `as_of`.

    Returns:
        {"signature": [keys], "similar": [{failure_id, job, error_code, action, outcome}]}
        newest first; action and outcome are None where there is no decision or no result.
    """
    sig = [r[0] for r in _all(conn, "SELECT key FROM signals WHERE failure_id = %s ORDER BY key",
                              (failure_id,))]
    if not sig:
        return {"signature": [], "similar": []}
    rows = _all(conn, f"""
        SELECT o.failure_id, j.job_name, o.error_code, d.action, oc.status
        FROM failures f
        JOIN failures o ON o.failure_id <> f.failure_id AND o.collected_at <= %s
                       AND {_t('o')} <= {_t('f')}
        JOIN job j ON j.job_id = o.job_id
        LEFT JOIN decision d ON d.failure_id = o.failure_id AND d.decided_at <= %s
        LEFT JOIN outcome oc ON oc.decision_id = d.decision_id AND oc.status = ANY(%s)
                            AND oc.observed_at <= %s
        WHERE f.failure_id = %s
          AND o.failure_id IN (
            SELECT s.failure_id FROM signals s WHERE s.failure_id IN (
              SELECT failure_id FROM signals WHERE key = ANY(%s)
              GROUP BY failure_id HAVING count(*) = %s)
            GROUP BY s.failure_id HAVING count(*) = %s)
        ORDER BY {_t('o')} DESC, o.failure_id DESC LIMIT %s""",
                (as_of, as_of, list(RESULTS), as_of, failure_id, sig, len(sig), len(sig), limit))
    return {"signature": sig,
            "similar": [{"failure_id": a, "job": b, "error_code": c, "action": d, "outcome": e}
                        for a, b, c, d, e in rows]}
