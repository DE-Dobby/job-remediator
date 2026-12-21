"""At most one re-run per failed attempt. See docs/rerun-guarantee.md.

A re-run is asked for from two places: the Airflow retry policy (sync mode: Airflow itself
runs the next try) and the side judge (async mode: it clears the task instance). Each can
happen twice for one failure: a worker restarts between clearing and writing down that it
did, two judges pick up the same failure, a person clears the task by hand first, the two
modes overlap. Before a re-run goes ahead two things must hold:

    the scheduler still agrees   the task instance is still failed and still on the try the
                                 decision was made for (`moved`, side judge). A person who
                                 cleared it, or a re-run that already failed again, moved it
    nobody else claimed it       `claim` inserts one ledger row per (decision) and per
                                 (run, try, generation); only the first insert wins
                                 (infra/sql/22-ops-migrate-rerun-claim.sql)

Both are checked when the re-run is about to be made, not when the decision was made: a
decision can wait (retry_after) and a queue row can be taken again after a crash.

A claim whose worker died stays `claimed` and the re-run is not repeated: the safe side of
"at most once". `remediator report` lists those; clear the task by hand.
"""
from __future__ import annotations

import os
import socket

from remediator import ledger

AIRFLOW_RETRY, SIDE_JUDGE = "airflow_retry", "side_judge"


def worker() -> str:
    """Who is claiming: host:pid."""
    return f"{socket.gethostname()}:{os.getpid()}"


def moved(ti: dict | None, attempt: int) -> str | None:
    """Return why the task instance no longer matches the decision, or None when it does.

    Args:
        ti: the task instance as Airflow's API returns it (None: not found).
        attempt: the try number the decision was made for.
    """
    if ti is None:
        return "the task instance no longer exists"
    state = ti.get("state")
    if state != "failed":
        return (f"the task instance is {state or 'cleared'}, not failed: somebody cleared or "
                f"re-ran it since the decision")
    try:
        number = int(ti.get("try_number"))
    except (TypeError, ValueError):
        return f"the task instance's try number is unreadable ({ti.get('try_number')!r})"
    if number != attempt:
        return (f"the task instance is on try {number}, the decision was made for try "
                f"{attempt}: it was re-run since")
    return None


def claim(run, decision_id: int, via: str, led=ledger, *, stack=None, approval=None,
          ti_facts=None) -> tuple[int | None, str | None]:
    """Claim the re-run of a decided attempt.

    Returns:
        (claim_id, None) when this caller may re-run; (None, why) when it may not. The
        ledger being unreachable raises: nothing is re-run on a guess.
    """
    from remediator import dispatch
    conn = led.connect()
    if stack is not None:
        stack.callback(conn.close)
    try:
        held = dispatch.validate(conn, run, decision_id, via, approval, ti_facts)
        if held:
            return None, held
        ids = led.ensure_run(conn, run)
        got = led.claim_rerun(conn, decision_id, ids, run, via, worker())
    finally:
        if stack is None:
            conn.close()
    if got["claimed"]:
        return got["claim_id"], None
    c = got["existing"]
    return None, (f"re-run already claimed ({c['state']}) by {c['via']} on {c['claimed_by']} at "
                  f"{c['claimed_at']:%Y-%m-%d %H:%M:%S}Z"
                  + (f": {c['detail']}" if c.get("detail") else "")
                  + "; one re-run per failed attempt")


def finish(claim_id: int | None, state: str, detail: str = "", led=ledger) -> None:
    """Write down what became of a claim. Never raises: the re-run already happened or not."""
    if claim_id is None:
        return
    try:
        conn = led.connect()
        try:
            led.finish_claim(conn, claim_id, state, detail)
        finally:
            conn.close()
    except Exception:                      # noqa: BLE001
        pass
