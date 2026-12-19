"""Telling a person: a decision that hands a failure to a human, a re-run that was held, an
incident. See docs/notify.md.

    REMEDIATOR_NOTIFY              extra channels, comma separated: slack, webhook. The log
                                   channel is always on and is what the remediator always did
    REMEDIATOR_NOTIFY_SLACK_URL    a Slack incoming-webhook URL
    REMEDIATOR_NOTIFY_WEBHOOK_URL  where a generic JSON POST goes
    REMEDIATOR_NOTIFY_WEBHOOK_SECRET   when set, the body is signed: header
                                   X-Remediator-Signature: sha256=<hex HMAC-SHA256 of the body>
    REMEDIATOR_NOTIFY_AIRFLOW_URL  the Airflow UI's base URL, for the link to a task's page;
                                   default: REMEDIATOR_AIRFLOW_API_URL without /api/v<N>
    REMEDIATOR_NOTIFY_TIMEOUT_S    per request (default 5)
    REMEDIATOR_NOTIFY_MAX_PER_HOUR messages one channel may send per hour, 0: no limit
                                   (default 30); a storm is cut off and recorded

The two URLs and the secret are read from the process environment only, never from .env or
a file in the repository: a Slack webhook URL is a credential.

What the module promises:

* One message per failure and one per incident (`Event.key`), per channel: what was sent is
  looked up in the ledger's `notification` table, so a second judgment, another worker or a
  restart sends nothing again.
* A notifier never changes a decision and never fails a judgment: `notify()` does not raise,
  a channel that fails is logged and recorded as 'failed', and the others still go out.
* Every attempt is recorded (sent, failed, suppressed, rate_limited) when a ledger
  connection is given. A failed message is not retried by itself.
* Free text (the reason, the evidence, the advice) goes through redact.redact() before it is
  stored, logged or sent. Job, DAG, task and run names are sent as they are: a person has to
  find them.
"""
from __future__ import annotations

import dataclasses
import datetime
import hashlib
import hmac
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request

from remediator import config
from remediator.redact import redact

CHANNELS = ("slack", "webhook")
KINDS = ("escalate", "held", "incident", "budget", "trip", "test")
SIGNATURE_HEADER = "X-Remediator-Signature"
EVENT_HEADER = "X-Remediator-Event"
SCHEMA_VERSION = 1
MAX_TEXT = 600           # one free-text field
MAX_EVIDENCE = 6         # lines of evidence

# What a person can do next, when the failure has no advice of its own (advice.py).
NEXT_STEP = {
    "escalate": "Look at the task log, fix the cause, then clear the task to run it again. "
                "Record what you did with `remediator resolve <failure_id>`.",
    "held": "The job's outputs are not declared safe to write twice, so nothing was re-run. "
            "If a second run is harmless, declare it in config/job_outputs.yaml "
            "(rerun_safe: yes) or re-run the task by hand.",
    "incident": "Several failures share one cause. Look at the shared resource first; "
                "the failures in it are not re-run until someone has.",
    "budget": "Automatic re-runs are stopped for this window; failures are left for a person. "
              "See `remediator report`; raise the limit (docs/safety-limits.md) only if the "
              "load is expected.",
    "trip": "Automatic re-runs are paused. Find what many jobs share (the catalog, storage, "
            "the cluster), then `remediator resume`; `remediator paused` lists the pauses.",
    "test": "Nothing to do: this is a test message from `remediator notify test`.",
}


def channels() -> tuple[str, ...]:
    """Return the extra channels REMEDIATOR_NOTIFY names, in order, without duplicates.
    Unknown words (a typo) and 'log' (always on) are dropped."""
    seen: list[str] = []
    for word in (config.get("REMEDIATOR_NOTIFY", "") or "").split(","):
        word = word.strip().lower()
        if word in CHANNELS and word not in seen:
            seen.append(word)
    return tuple(seen)


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def _float(name: str, default: float) -> float:
    try:
        return float(config.get(name, str(default)) or default)
    except ValueError:
        return default


def max_per_hour() -> int:
    try:
        return int(config.get("REMEDIATOR_NOTIFY_MAX_PER_HOUR", "30") or 30)
    except ValueError:
        return 30


def _clean(text, limit: int = MAX_TEXT) -> str:
    """Mask secrets, collapse the whitespace and cut. Free text only."""
    return re.sub(r"\s+", " ", redact(str(text or ""))).strip()[:limit]


@dataclasses.dataclass
class Event:
    """One thing to tell a person. Free-text fields are redacted when it is built.

    Attributes:
        kind: 'escalate' (handed to a person), 'held' (a re-run was refused for safety),
            'incident' (a group of failures with one suspected cause) or 'test'.
        key: what makes two events the same message: 'failure:<id>' or 'incident:<id>'.
        why: why it was not re-run automatically.
        evidence: a few lines of what was seen, the classifier's own evidence first.
        link: the Airflow task page, when the base URL is known.
        log_line: the line the log channel writes; default is built from the fields.
    """

    kind: str
    key: str
    title: str
    job: str = ""
    dag: str = ""
    task: str = ""
    run: str = ""
    attempt: int | None = None
    error_code: str | None = None
    failure_mode: str | None = None
    action: str = "escalate"
    why: str = ""
    evidence: list[str] = dataclasses.field(default_factory=list)
    next_step: str = ""
    link: str | None = None
    failure_id: int | None = None
    decision_id: int | None = None
    incident_id: int | None = None
    members: int | None = None
    advice: str | None = None
    log_line: str | None = None
    actions: dict = dataclasses.field(default_factory=dict)

    def __post_init__(self):
        self.title = _clean(self.title, 200)
        self.why = _clean(self.why)
        self.evidence = [_clean(e, 240) for e in (self.evidence or []) if e][:MAX_EVIDENCE]
        self.next_step = _clean(self.next_step or NEXT_STEP.get(self.kind, ""))
        self.advice = _clean(self.advice) or None
        if self.log_line is not None:
            self.log_line = _clean(self.log_line, 400)

    def line(self) -> str:
        """The one line the log channel writes."""
        if self.log_line:
            return self.log_line
        where = "/".join(p for p in (self.dag, self.task) if p) or self.job
        return (f"ALERT {self.kind} {where} run {self.run} try {self.attempt}: "
                f"{self.error_code or 'unknown'}: {self.why}")[:400]


def airflow_link(run) -> str | None:
    """Return the Airflow 3 UI page of the task a RunIdentity names, or None."""
    base = _env("REMEDIATOR_NOTIFY_AIRFLOW_URL") or (config.AIRFLOW_API_URL or "")
    base = re.sub(r"/api/v\d+/?$|/api/?$", "", base.strip().rstrip("/"))
    if not base or not getattr(run, "workflow_id", "") or not getattr(run, "run_key", None) \
            or not str(getattr(run, "scheduler", "")).startswith("airflow"):
        return None
    q = lambda s: urllib.parse.quote(str(s), safe="")      # noqa: E731
    link = f"{base}/dags/{q(run.workflow_id)}/runs/{q(run.run_key)}/tasks/{q(run.task_id or run.job)}"
    if getattr(run, "map_index", -1) >= 0:
        link += f"/mapped/{run.map_index}"
    return link


def event_for(kind: str, *, run, cls: dict | None, failure_id: int | None,
              decision_id: int | None, why: str, action: str = "escalate",
              incident_id: int | None = None, members: int | None = None,
              advice: str | None = None, log_line: str | None = None) -> Event:
    """Build the event of one judged failure.

    The key is the incident's when the failure is in one (one message for the group), the
    failure's otherwise.
    """
    cls = cls or {}
    key = f"incident:{incident_id}" if incident_id else f"failure:{failure_id}"
    where = "/".join(p for p in (run.workflow_id, run.task_id) if p) or run.job
    what = {"incident": "incident", "held": "re-run held", "escalate": "needs a person",
            "test": "test"}[kind]
    code = cls.get("error_code") or "unknown"
    return Event(
        kind=kind, key=key, title=f"{where}: {code} ({what})", job=run.job,
        dag=run.workflow_id, task=run.task_id or run.job, run=str(run.run_key or ""),
        attempt=run.attempt, error_code=cls.get("error_code"),
        failure_mode=cls.get("failure_mode"), action=action, why=why,
        evidence=list(cls.get("evidence") or []), link=airflow_link(run),
        failure_id=failure_id, decision_id=decision_id, incident_id=incident_id,
        members=members, advice=advice, log_line=log_line)


# ---------------------------------------------------------------- payloads

def _slack_escape(text: str) -> str:
    """Slack reads &, < and > as markup: a log line must not become a link or a mention."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def slack_payload(ev: Event) -> dict:
    """The body of a Slack incoming webhook: a readable mrkdwn message."""
    e = _slack_escape
    icon = {"escalate": ":rotating_light:", "held": ":octagonal_sign:",
            "incident": ":fire:", "budget": ":no_entry:", "trip": ":fire:",
            "test": ":white_check_mark:"}[ev.kind]
    head = {"escalate": "Needs a person: not re-run automatically",
            "held": "Re-run held: not safe to run again without a person",
            "incident": "Incident: several failures, one suspected cause",
            "budget": "Re-run budget used up: automatic re-runs are stopped",
            "trip": "Automatic re-runs paused: many jobs failed at once",
            "test": "Test message from the remediator"}[ev.kind]
    lines = [f"{icon} *{head}*"]
    ident = [("Job", ev.job), ("DAG", ev.dag), ("Task", ev.task), ("Run", ev.run),
             ("Try", ev.attempt)]
    lines.append(" | ".join(f"*{k}* `{e(str(v))}`" for k, v in ident if v not in ("", None)))
    err = ev.error_code and (ev.error_code + (f"/{ev.failure_mode}" if ev.failure_mode else ""))
    if err:
        lines.append(f"*Error type:* `{e(err)}`")
    if ev.incident_id:
        lines.append(f"*Incident:* #{ev.incident_id}"
                     + (f" ({ev.members} failures)" if ev.members else ""))
    if ev.why:
        lines.append(f"*Why it was not re-run:* {e(ev.why)}")
    if ev.evidence:
        lines.append("*Evidence:*\n" + "\n".join(f"• {e(x)}" for x in ev.evidence))
    if ev.advice:
        lines.append(f"*Suggested cause (model, unverified):* {e(ev.advice)}")
    lines.append(f"*Next step:* {e(ev.next_step)}")
    if ev.link:
        lines.append(f"*Airflow:* <{ev.link}|task page and log>")
    ids = " ".join(f"{n}={v}" for n, v in (("failure", ev.failure_id),
                                           ("decision", ev.decision_id)) if v)
    if ids:
        lines.append(f"_{ids}_")
    text = "\n".join(lines)
    if ev.actions:
        from remediator.review import LABELS
        return {"text": text, "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": text[:3000]}},
            {"type": "actions", "elements": [
                {"type": "button", "action_id": purpose, "url": url,
                 "text": {"type": "plain_text", "text": LABELS[purpose]}}
                for purpose, url in ev.actions.items()]}]}
    return {"text": text}


def webhook_payload(ev: Event) -> dict:
    """The body of the generic webhook. Field names are the contract; see docs/notify.md."""
    return {
        **({"actions": ev.actions} if ev.actions else {}),
        "schema": SCHEMA_VERSION, "event": ev.kind, "key": ev.key,
        "sent_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "title": ev.title, "job": ev.job, "dag": ev.dag, "task": ev.task, "run": ev.run,
        "attempt": ev.attempt, "error_type": ev.error_code, "failure_mode": ev.failure_mode,
        "action": ev.action, "why": ev.why, "evidence": ev.evidence, "advice": ev.advice,
        "next_step": ev.next_step, "link": ev.link, "failure_id": ev.failure_id,
        "decision_id": ev.decision_id, "incident_id": ev.incident_id, "members": ev.members,
    }


def sign(body: bytes, secret: str) -> str:
    """Return the header value for `body`: 'sha256=' and the hex HMAC-SHA256."""
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


# ---------------------------------------------------------------- sending

class NotifyError(Exception):
    """A channel could not deliver. The message is safe to log: it never holds a URL."""


def _post(url: str, body: bytes, headers: dict, timeout: float) -> str:
    """POST `body`; return 'HTTP <status>'. Raises NotifyError, never with the URL in it."""
    if urllib.parse.urlparse(url).scheme not in ("http", "https"):
        raise NotifyError("the URL is not http or https")
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read(512)
            return f"HTTP {resp.status}"
    except urllib.error.HTTPError as exc:
        raise NotifyError(f"HTTP {exc.code}") from None
    except urllib.error.URLError as exc:
        raise NotifyError(f"unreachable: {type(exc.reason).__name__}") from None
    except (OSError, ValueError) as exc:
        raise NotifyError(f"{type(exc).__name__}") from None


def _send(channel: str, ev: Event, log) -> str:
    """Deliver on one channel; return a short detail. Raises NotifyError."""
    timeout = _float("REMEDIATOR_NOTIFY_TIMEOUT_S", 5.0)
    if channel == "slack":
        url = _env("REMEDIATOR_NOTIFY_SLACK_URL")
        if not url:
            raise NotifyError("REMEDIATOR_NOTIFY_SLACK_URL is not set")
        return _post(url, json.dumps(slack_payload(ev), ensure_ascii=False).encode(), {}, timeout)
    if channel == "webhook":
        url = _env("REMEDIATOR_NOTIFY_WEBHOOK_URL")
        if not url:
            raise NotifyError("REMEDIATOR_NOTIFY_WEBHOOK_URL is not set")
        body = json.dumps(webhook_payload(ev), ensure_ascii=False).encode()
        headers = {EVENT_HEADER: ev.kind}
        secret = _env("REMEDIATOR_NOTIFY_WEBHOOK_SECRET")
        if secret:
            headers[SIGNATURE_HEADER] = sign(body, secret)
        return _post(url, body, headers, timeout)
    log(ev.line())                         # 'log'
    return "logged"


# ---------------------------------------------------------------- ledger

def _rollback(conn) -> None:
    try:
        conn.rollback()
    except Exception:                      # noqa: BLE001
        pass


def _already_sent(conn, key: str, channel: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM notification WHERE dedupe_key = %s AND channel = %s "
                    "AND status = 'sent' AND kind <> 'test' LIMIT 1", (key, channel))
        found = cur.fetchone() is not None
    conn.commit()
    return found


def _sent_last_hour(conn, channel: str) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM notification WHERE channel = %s AND status = 'sent' "
                    "AND attempted_at > now() - interval '1 hour'", (channel,))
        n = cur.fetchone()[0]
    conn.commit()
    return n


def _record(conn, ev: Event, channel: str, status: str, detail: str) -> None:
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO notification (kind, channel, dedupe_key, status, failure_id,
                                                 decision_id, incident_id, detail)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (ev.kind, channel, ev.key, status, ev.failure_id, ev.decision_id,
                     ev.incident_id, _clean(detail, 200)))
    conn.commit()


def _one(channel: str, ev: Event, conn, log) -> dict:
    """Send one event on one channel, or say why not. Never raises."""
    out = {"channel": channel, "status": "failed", "detail": ""}
    try:
        if conn is not None and ev.kind != "test":
            try:
                if _already_sent(conn, ev.key, channel):
                    out.update(status="suppressed", detail="already sent")
                elif channel != "log" and max_per_hour() > 0 \
                        and _sent_last_hour(conn, channel) >= max_per_hour():
                    out.update(status="rate_limited",
                               detail=f"{max_per_hour()} message(s) per hour reached")
            except Exception as exc:       # noqa: BLE001 - an unreadable ledger sends anyway
                _rollback(conn)
                log(f"notify: could not read the notification ledger - {type(exc).__name__}")
        if out["status"] == "failed":
            try:
                out.update(status="sent", detail=_send(channel, ev, log))
            except NotifyError as exc:
                out["detail"] = str(exc)
                log(f"notify {channel}: not delivered ({exc}); the decision stands")
            except Exception as exc:       # noqa: BLE001
                out["detail"] = type(exc).__name__
                log(f"notify {channel}: not delivered ({type(exc).__name__}); the decision stands")
        elif out["status"] == "rate_limited":
            log(f"notify {channel}: rate limited ({out['detail']}); {ev.key} not sent")
    except Exception as exc:               # noqa: BLE001
        out["detail"] = type(exc).__name__
    if conn is not None:
        try:
            _record(conn, ev, channel, out["status"], out["detail"])
        except Exception as exc:           # noqa: BLE001 - recording never fails a judgment
            _rollback(conn)
            if "notification_one_sent" in str(exc):
                out.update(status="suppressed", detail="sent by another worker")
            else:
                log(f"notify: could not record the attempt - {type(exc).__name__}")
    return out


def notify(ev: Event, conn=None, log=print, only: tuple[str, ...] | None = None) -> list[dict]:
    """Tell a person, on the log and on every configured channel. Never raises.

    Args:
        conn: an open ledger connection: attempts are recorded, a message already sent for
            `ev.key` is not sent again and a channel past its hourly limit is skipped.
            Without one nothing is recorded or deduplicated (`notify test`).
        only: send on exactly these channels (log included), not the configured ones.

    Returns:
        One dict per channel: channel, status (sent, failed, suppressed, rate_limited),
        detail.
    """
    try:
        names = ("log", *channels()) if only is None else tuple(only)
    except Exception:                      # noqa: BLE001
        names = ("log",)
    if conn is not None and set(names) & set(CHANNELS) and _env("REMEDIATOR_REVIEW_URL"):
        try:
            from remediator import review
            ev = dataclasses.replace(ev, actions=review.issue(conn, ev))
        except Exception:
            _rollback(conn)
            log("Review links unavailable")
    results = []
    for name in names:
        try:
            results.append(_one(name, ev, conn, log))
        except Exception as exc:           # noqa: BLE001
            results.append({"channel": name, "status": "failed", "detail": type(exc).__name__})
    return results


def sample_event() -> Event:
    """The message `remediator notify test` sends."""
    return Event(
        kind="test", key="test", title="remediator notify test", job="example_job",
        dag="example_dag", task="example_task", run="manual__test", attempt=1,
        error_code="heap", failure_mode="generic_heap", why="this is a test, nothing failed",
        evidence=["a test message: if you can read this, the channel works"],
        link=None)
