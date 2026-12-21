"""The daily summary: one message saying what failed, what recovered and what needs a
person. See docs/daily-summary.md.

"Recovered" means the task instance that failed is in state success now, as Airflow says.
What the tool did and what Airflow's own retries did are told apart. A task that is still
being tried, or whose state cannot be asked, is counted as neither.

Sent over the notification channels (notify.py), each on its own: a channel's next summary
starts where its last delivered one ended.
"""
from __future__ import annotations

import datetime
import json
import logging

from remediator import config, ledger, notify

log = logging.getLogger(__name__)

FIRST_WINDOW = datetime.timedelta(hours=24)
SENDING_STALE = datetime.timedelta(minutes=15)
MAX_LINES = 30
RUNNING = frozenset(("running", "queued", "scheduled", "deferred", "restarting",
                     "up_for_retry", "up_for_reschedule", "none"))
ORDER = {"needs you": 0, "unknown": 1, "still running": 2, "recovered": 3}


def outcome(state: str | None) -> str:
    """What a task instance's state now says about a failure of it."""
    if state == "success":
        return "recovered"
    if state == "failed":
        return "needs you"
    if state in RUNNING:
        return "still running"
    return "unknown"


def _failed_runs(conn, since, until, carried: list[int]) -> list[dict]:
    """The task runs that failed in the period, and the ones carried over undecided."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (r.job_run_id)
                   r.job_run_id, j.workflow_id, j.task_id, j.scheduler, r.external_run_id,
                   r.map_index, f.failure_id, coalesce(e.name, f.error_code, 'not classified'),
                   d.action, d.reason, d.airflow_decides, d.wait_s, d.mode, f.suggest_path,
                   f.suggest_to
            FROM failures f JOIN job_run r USING (job_run_id) JOIN job j ON j.job_id = r.job_id
            LEFT JOIN error_types e ON e.error_code = f.error_code
            LEFT JOIN decision d ON d.failure_id = f.failure_id
            WHERE j.scheduler = %s AND ((f.collected_at >= %s AND f.collected_at < %s)
                                        OR r.job_run_id = ANY(%s))
            ORDER BY r.job_run_id, f.failure_id DESC""",
                    (config.SCHEDULER, since, until, carried))
        keys = ("job_run_id", "dag", "task", "scheduler", "run", "map_index", "failure_id",
                "cause", "action", "reason", "airflow_decides", "wait_s", "mode",
                "path", "to")
        items = [dict(zip(keys, row)) for row in cur.fetchall()]
        for i in items:
            cur.execute("""SELECT runs, state, reason FROM recovery WHERE job_run_id = %s
                           ORDER BY try_number DESC LIMIT 1""", (i["job_run_id"],))
            i["recovery"] = cur.fetchone()
            cur.execute("SELECT DISTINCT via FROM rerun_claim WHERE job_run_id = %s",
                        (i["job_run_id"],))
            i["via"] = {row[0] for row in cur.fetchall()}
            cur.execute("""SELECT tasks FROM downstream_restart WHERE job_run_id = %s
                           AND state = 'done'""", (i["job_run_id"],))
            i["restarted"] = [row[0] for row in cur.fetchall()]
    conn.commit()
    return items


def done_about(item: dict, result: str) -> str:
    """What was done, keeping the tool's part apart from Airflow's own retries."""
    said = []
    if item["mode"] == "observe":
        said.append("only recorded, in observe mode")
    elif item["recovery"]:
        runs, state, why = item["recovery"]
        said.append(f"tool kept it alive past its retries, {runs} late run(s)")
        if state == "gave_up":
            said.append(f"then stopped: {notify._clean(why, 90)}")
    elif "side_judge" in item["via"]:
        said.append("tool cleared it to run again")
    elif item["action"] == "adjust" and "airflow_retry" in item["via"]:
        said.append(f"tool set {item['path']}={item['to']} for Airflow's retry")
    elif item["action"] == "escalate" and not item["airflow_decides"]:
        said.append(f"tool stopped the retries: {notify._clean(item['reason'], 90)}")
    elif "airflow_retry" in item["via"] or item["airflow_decides"]:
        said.append("Airflow's own retries"
                    + (" (tool made them wait longer)" if item["wait_s"] else
                       "; tool did nothing"))
    else:
        said.append("tool did not re-run it")
    if result == "recovered" and said[0].startswith("tool did not"):
        said = ["Airflow's retry or a person cleared it; tool did not re-run it"]
    if result == "recovered" and said[0].startswith("tool stopped"):
        said.append("cleared and run again since, not by the tool")
    if item["restarted"]:
        said.append(f"tool started downstream again: {', '.join(item['restarted'])}")
    return "; ".join(said)


def by_tool(item: dict) -> bool:
    """True when the tool did something that made the task run again differently."""
    return item["mode"] != "observe" and bool(
        item["recovery"] or "side_judge" in item["via"]
        or (item["action"] == "adjust" and "airflow_retry" in item["via"]))


def build(conn, since, until, carried: list[int], states) -> dict | None:
    """The summary of a period, or None when nothing failed in it.

    Args:
        states: callable(list of items) -> {job_run_id: task instance state}, asking
            Airflow. A run it leaves out is 'unknown'.
    """
    items = _failed_runs(conn, since, until, carried)
    if not items:
        return None
    try:
        now = states(items)
    except Exception as exc:                   # noqa: BLE001 - said in the message
        log.warning("could not ask Airflow for task states (%s: %s)", type(exc).__name__, exc)
        now = {}
    for i in items:
        i["result"] = outcome(now.get(i["job_run_id"]))
        i["done"] = notify._clean(done_about(i, i["result"]))
        i["link"] = notify.airflow_link(_Run(i))
    items.sort(key=lambda i: (ORDER[i["result"]], i["dag"], i["task"], i["run"]))
    count = {k: sum(i["result"] == k for i in items) for k in ORDER}
    tool = sum(i["result"] == "recovered" and by_tool(i) for i in items)
    title = (f"{len(items)} failed, {count['recovered']} recovered, "
             f"{count['needs you']} need{'s' if count['needs you'] == 1 else ''} you")
    if count["still running"]:
        title += f", {count['still running']} still running"
    if count["unknown"]:
        title += f", {count['unknown']} unknown"
    return {"title": title, "counts": {"failed": len(items), "recovered": count["recovered"],
                                       "recovered_by_tool": tool,
                                       "needs_you": count["needs you"],
                                       "still_running": count["still running"],
                                       "unknown": count["unknown"]},
            "items": items, "since": since, "until": until}


class _Run:
    def __init__(self, i: dict) -> None:
        self.workflow_id, self.task_id, self.job = i["dag"], i["task"], i["task"]
        self.run_key, self.map_index, self.scheduler = i["run"], i["map_index"], i["scheduler"]


def line(i: dict) -> str:
    where = f"{i['dag']}.{i['task']}"
    if i["map_index"] >= 0:
        where += f"[{i['map_index']}]"
    result = {"needs you": "NEEDS YOU", "still running": "still running",
              "recovered": "recovered", "unknown": "state unknown"}[i["result"]]
    return f"{result} | {where} ({i['run']}) | {i['cause']} | {i['done']}"


def text(s: dict, links: str = "plain") -> str:
    """The message. `links`: 'plain' or 'slack' (escaped, with <url|text>)."""
    utc = datetime.timezone.utc
    esc = notify._slack_escape if links == "slack" else (lambda t: t)
    out = [s["title"], f"{s['since'].astimezone(utc):%Y-%m-%d %H:%M} to "
           f"{s['until'].astimezone(utc):%Y-%m-%d %H:%M} UTC; "
           f"{s['counts']['recovered_by_tool']} of the recovered by the tool"]
    for i in s["items"][:MAX_LINES]:
        link = ""
        if i["link"]:
            link = f" | <{i['link']}|task>" if links == "slack" else f" | {i['link']}"
        out.append(f"- {esc(line(i))}{link}")
    if len(s["items"]) > MAX_LINES:
        out.append(f"and {len(s['items']) - MAX_LINES} more: `remediator report`")
    return "\n".join(out)


def webhook_body(s: dict) -> dict:
    return {"schema": notify.SCHEMA_VERSION, "event": "summary", "title": s["title"],
            "since": s["since"].isoformat(timespec="seconds"),
            "until": s["until"].isoformat(timespec="seconds"), "counts": s["counts"],
            "failures": [{k: i[k] for k in ("dag", "task", "run", "map_index", "cause",
                                            "done", "result", "link", "failure_id")}
                         for i in s["items"]],
            "text": text(s)}


def _deliver(channel: str, s: dict, out) -> str:
    """Send on one channel. Raises notify.NotifyError."""
    if channel == "log":
        out("remediator summary: " + text(s))
        return "logged"
    timeout = notify._float("REMEDIATOR_NOTIFY_TIMEOUT_S", 5.0)
    name = f"REMEDIATOR_NOTIFY_{channel.upper()}_URL"
    url = notify._env(name)
    if not url:
        raise notify.NotifyError(f"{name} is not set")
    headers = {}
    if channel == "slack":
        body = json.dumps({"text": text(s, "slack")}, ensure_ascii=False).encode()
    else:
        body = json.dumps(webhook_body(s), ensure_ascii=False).encode()
        headers[notify.EVENT_HEADER] = "summary"
        secret = notify._env("REMEDIATOR_NOTIFY_WEBHOOK_SECRET")
        if secret:
            headers[notify.SIGNATURE_HEADER] = notify.sign(body, secret)
    return notify._post(url, body, headers, timeout)


def _last_sent(conn, channel: str, until) -> tuple:
    with conn.cursor() as cur:
        cur.execute("""UPDATE summary SET status = 'failed', detail = 'the sender stopped'
                       WHERE channel = %s AND status = 'sending' AND at < %s""",
                    (channel, until - SENDING_STALE))
        cur.execute("""SELECT period_end, open_runs FROM summary
                       WHERE channel = %s AND status = 'sent'
                       ORDER BY period_end DESC LIMIT 1""", (channel,))
        got = cur.fetchone()
        if not got:
            # Never delivered: from where the first attempt began, so nothing drops out
            cur.execute("SELECT min(period_start) FROM summary WHERE channel = %s", (channel,))
            first = cur.fetchone()[0]
    conn.commit()
    if got:
        return got[0], list(got[1])
    return first or until - FIRST_WINDOW, []


def send(states, out=log.info) -> dict[str, str]:
    """Send each channel the summary of what happened since its last one.

    Returns:
        {channel: 'sent' | 'nothing' | 'busy' | 'failed: why'}. A failed channel keeps its
        period: the next call, or tomorrow's, sends it again with what came since.
    """
    results = {}
    conn = ledger.connect()
    try:
        until = ledger.now(conn)
        for channel in ("log", *notify.channels()):
            since, carried = _last_sent(conn, channel, until)
            s = build(conn, since, until, carried, states)
            if not s:
                results[channel] = "nothing"
                continue
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO summary (channel, period_start, period_end, status)
                               VALUES (%s, %s, %s, 'sending') ON CONFLICT DO NOTHING
                               RETURNING summary_id""", (channel, since, until))
                got = cur.fetchone()
            conn.commit()
            if not got:
                results[channel] = "busy"      # somebody else is sending this period
                continue
            open_runs = [i["job_run_id"] for i in s["items"]
                         if i["result"] in ("still running", "unknown")]
            try:
                detail, status = _deliver(channel, s, out), "sent"
                results[channel] = "sent"
            except notify.NotifyError as exc:
                detail, status = str(exc), "failed"
                results[channel] = f"failed: {exc}"
                log.warning("summary not delivered on %s: %s", channel, exc)
            with conn.cursor() as cur:
                cur.execute("""UPDATE summary SET status = %s, detail = %s, open_runs = %s
                               WHERE summary_id = %s""", (status, detail, open_runs, got[0]))
            conn.commit()
    finally:
        conn.close()
    return results


def api_states(items: list[dict]) -> dict:
    """Task states over Airflow's REST API (the command line has no other way to ask)."""
    from remediator.jobtypes import airflow_api
    out = {}
    for i in items:
        ti = airflow_api.task_instance(i["dag"], i["run"], i["task"], i["map_index"])
        if ti:
            out[i["job_run_id"]] = ti.get("state") or "none"
    return out
