"""Notifications: the channels, the message, redaction, dedupe, and that a notifier never
changes a decision. The ledger side (recording, dedupe, rate limit) runs against a real
Postgres in test_promotion_db.py; here the flows run on the in-memory ledger."""
import hashlib
import hmac
import urllib.request

import pytest

from remediator import cli, config, core, notify
from remediator.core import RunIdentity
from tests.conftest import REAL_URLOPEN


@pytest.fixture(autouse=True)
def env(monkeypatch):
    for name in ("REMEDIATOR_NOTIFY", "REMEDIATOR_NOTIFY_SLACK_URL", "REMEDIATOR_NOTIFY_WEBHOOK_URL",
                 "REMEDIATOR_NOTIFY_WEBHOOK_SECRET", "REMEDIATOR_NOTIFY_AIRFLOW_URL",
                 "REMEDIATOR_NOTIFY_MAX_PER_HOUR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", "/nonexistent/.env")
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)   # only local servers here


@pytest.fixture
def memory(monkeypatch):
    """The notification table, in memory, for flows that run on the in-memory ledger."""
    rows = []
    monkeypatch.setattr(notify, "_already_sent", lambda conn, key, ch: any(
        r["key"] == key and r["channel"] == ch and r["status"] == "sent" for r in rows))
    monkeypatch.setattr(notify, "_sent_last_hour", lambda conn, ch: sum(
        r["channel"] == ch and r["status"] == "sent" for r in rows))
    monkeypatch.setattr(notify, "_record", lambda conn, ev, ch, status, detail: rows.append(
        {"key": ev.key, "channel": ch, "status": status, "detail": detail, "kind": ev.kind}))
    return rows


def event(**kw):
    base = dict(kind="escalate", key="failure:1", title="dag/task: heap", job="j", dag="d",
                task="t", run="r1", attempt=2, error_code="heap", failure_mode="generic_heap",
                why="reached the maximum of 3 attempts", evidence=["driver OOM"],
                failure_id=1, decision_id=2)
    return notify.Event(**{**base, **kw})


# ---------------------------------------------------------------- configuration

@pytest.mark.parametrize("value, expected", [
    ("", ()), ("slack", ("slack",)), ("slack,webhook", ("slack", "webhook")),
    (" Webhook , slack ,log", ("webhook", "slack")), ("slak", ()), ("slack,slack", ("slack",))])
def test_channels_come_from_the_setting_and_a_typo_adds_none(monkeypatch, value, expected):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", value)
    assert notify.channels() == expected


def test_the_default_is_the_log_alone(hook):
    out = notify.notify(event(), None, lambda m: None)
    assert [(r["channel"], r["status"]) for r in out] == [("log", "sent")]
    assert hook.requests == []


# ---------------------------------------------------------------- webhook

def test_the_webhook_gets_json_and_a_signature_when_there_is_a_secret(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url + "/in")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_SECRET", "s3cret")
    out = notify.notify(event(link="https://af/x"), None, lambda m: None)
    assert [(r["channel"], r["status"]) for r in out] == [("log", "sent"), ("webhook", "sent")]
    [req] = hook.requests
    assert req["path"] == "/in" and req["headers"]["Content-Type"] == "application/json"
    assert req["headers"]["X-Remediator-Event"] == "escalate"
    want = "sha256=" + hmac.new(b"s3cret", req["body"], hashlib.sha256).hexdigest()
    assert req["headers"]["X-Remediator-Signature"] == want
    body = hook.json()
    assert (body["event"], body["job"], body["dag"], body["task"], body["run"], body["attempt"],
            body["error_type"], body["why"], body["failure_id"], body["link"]) == (
        "escalate", "j", "d", "t", "r1", 2, "heap", "reached the maximum of 3 attempts", 1,
        "https://af/x")
    assert body["evidence"] == ["driver OOM"] and body["next_step"]


def test_without_a_secret_the_body_is_not_signed(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    notify.notify(event(), None, lambda m: None)
    assert "X-Remediator-Signature" not in hook.requests[0]["headers"]


# ---------------------------------------------------------------- slack

def test_the_slack_message_is_readable_and_has_what_a_person_needs(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", hook.url + "/services/T/B/X")
    ev = event(why="no re-run: <!channel> the job may have written", advice="raise memory",
               link="https://af/dags/d/runs/r1/tasks/t", incident_id=7, members=3)
    notify.notify(ev, None, lambda m: None, only=("slack",))
    text = hook.json()["text"]
    for part in ("Needs a person", "`j`", "`d`", "`t`", "`r1`", "heap/generic_heap",
                 "Why it was not re-run", "driver OOM", "raise memory", "Next step",
                 "<https://af/dags/d/runs/r1/tasks/t|task page and log>", "Incident:* #7 (3 failures)",
                 "failure=1 decision=2"):
        assert part in text, part
    assert "<!channel>" not in text and "&lt;!channel&gt;" in text   # no mention from a log line


def test_a_held_rerun_and_an_incident_say_so(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", hook.url)
    notify.notify(event(kind="held", why="outputs not declared safe"), None, lambda m: None,
                  only=("slack",))
    notify.notify(event(kind="incident", key="incident:4", incident_id=4), None,
                  lambda m: None, only=("slack",))
    assert "Re-run held" in hook.json(0)["text"] and "config/job_outputs.yaml" in hook.json(0)["text"]
    assert "Incident:" in hook.json(1)["text"]


# ---------------------------------------------------------------- redaction

def test_secrets_in_the_message_are_masked_on_every_channel(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack,webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", hook.url)
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    ev = event(why="connect postgresql://app:hunter2@db.internal/x failed password=hunter2",
               evidence=["Authorization: Bearer abcdefghijklmnop", "AKIAABCDEFGHIJKLMNOP seen"],
               advice="token=hunter2 expired")
    lines = []
    notify.notify(ev, None, lines.append)
    sent = b"".join(r["body"] for r in hook.requests).decode() + "\n".join(lines)
    assert "hunter2" not in sent and "abcdefghijklmnop" not in sent
    assert "AKIAABCDEFGHIJKLMNOP" not in sent and "app:hunter2" not in sent


# ---------------------------------------------------------------- failures

@pytest.mark.parametrize("status", [500, 404, 429])
def test_a_channel_that_answers_with_an_error_is_logged_and_does_not_raise(hook, monkeypatch, status):
    hook.status = status
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", hook.url + "/secret-path-token")
    lines = []
    out = notify.notify(event(), None, lines.append)
    assert [(r["channel"], r["status"], r["detail"]) for r in out][1] == (
        "slack", "failed", f"HTTP {status}")
    assert not any("secret-path-token" in line for line in lines)      # the URL is a credential


def test_an_unreachable_or_unconfigured_channel_fails_alone_and_the_others_go_out(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack,webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", "http://127.0.0.1:9/never")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    monkeypatch.setenv("REMEDIATOR_NOTIFY_TIMEOUT_S", "1")
    out = {r["channel"]: r for r in notify.notify(event(), None, lambda m: None)}
    assert out["slack"]["status"] == "failed" and "unreachable" in out["slack"]["detail"]
    assert out["webhook"]["status"] == "sent" and len(hook.requests) == 1
    monkeypatch.delenv("REMEDIATOR_NOTIFY_WEBHOOK_URL")
    out = {r["channel"]: r for r in notify.notify(event(), None, lambda m: None)}
    assert out["webhook"]["status"] == "failed" and "is not set" in out["webhook"]["detail"]


def test_a_url_that_is_not_http_is_refused(monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", "file:///etc/passwd")
    out = notify.notify(event(), None, lambda m: None)
    assert out[1]["status"] == "failed" and "not http" in out[1]["detail"]


def test_the_urls_are_read_from_the_process_environment_only(hook, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(f"REMEDIATOR_NOTIFY=webhook\nREMEDIATOR_NOTIFY_WEBHOOK_URL={hook.url}\n")
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", str(env_file))
    assert notify.channels() == ("webhook",)           # the choice of channel may be in .env
    out = notify.notify(event(), None, lambda m: None)
    assert out[1]["status"] == "failed" and hook.requests == []   # the URL may not


# ---------------------------------------------------------------- dedupe and rate limit

def test_one_message_per_failure_and_one_per_incident(hook, monkeypatch, memory):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    conn = object()
    for _ in range(3):
        notify.notify(event(key="failure:1"), conn, lambda m: None)
    assert len(hook.requests) == 1
    notify.notify(event(key="failure:2"), conn, lambda m: None)
    notify.notify(event(kind="incident", key="incident:9"), conn, lambda m: None)
    notify.notify(event(kind="incident", key="incident:9", failure_id=5), conn, lambda m: None)
    assert [r["key"] for r in hook.requests and memory if r["channel"] == "webhook"
            and r["status"] == "sent"] == ["failure:1", "failure:2", "incident:9"]
    assert len(hook.requests) == 3
    assert sum(r["status"] == "suppressed" for r in memory if r["channel"] == "webhook") == 3


def test_a_failed_message_is_recorded_and_tried_again_by_the_next_call(hook, monkeypatch, memory):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    hook.status = 503
    notify.notify(event(), object(), lambda m: None)
    hook.status = 200
    notify.notify(event(), object(), lambda m: None)
    assert [r["status"] for r in memory if r["channel"] == "webhook"] == ["failed", "sent"]


def test_a_storm_is_cut_off_at_the_hourly_limit_and_recorded(hook, monkeypatch, memory):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    monkeypatch.setenv("REMEDIATOR_NOTIFY_MAX_PER_HOUR", "2")
    lines = []
    for i in range(5):
        notify.notify(event(key=f"failure:{i}"), object(), lines.append)
    assert len(hook.requests) == 2
    assert [r["status"] for r in memory if r["channel"] == "webhook"] == [
        "sent", "sent", "rate_limited", "rate_limited", "rate_limited"]
    assert any("rate limited" in line for line in lines)


def test_a_broken_ledger_neither_stops_the_message_nor_raises(hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    out = notify.notify(event(), object(), lambda m: None)    # no cursor(): every query fails
    assert out[1]["status"] == "sent" and len(hook.requests) == 1


# ---------------------------------------------------------------- link and builder

def test_the_link_is_the_airflow_task_page(monkeypatch):
    run = RunIdentity("j", "manual__2026-01-01", 1, scheduler="airflow:prod", workflow_id="my dag",
                      task_id="load")
    assert notify.airflow_link(run) is None                       # no base URL known
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "http://af:8080/api/v2")
    assert notify.airflow_link(run) == "http://af:8080/dags/my%20dag/runs/manual__2026-01-01/tasks/load"
    monkeypatch.setenv("REMEDIATOR_NOTIFY_AIRFLOW_URL", "https://af.example/")
    assert notify.airflow_link(run).startswith("https://af.example/dags/")
    assert notify.airflow_link(RunIdentity("j", "r", 1, scheduler="manual")) is None


def test_event_for_keys_on_the_incident_when_there_is_one():
    run = RunIdentity("j", "r1", 2, scheduler="airflow:x", workflow_id="d", task_id="t")
    cls = {"error_code": "heap", "failure_mode": "generic_heap", "evidence": ["a", "b"]}
    a = notify.event_for("escalate", run=run, cls=cls, failure_id=3, decision_id=4, why="w")
    b = notify.event_for("incident", run=run, cls=cls, failure_id=3, decision_id=4, why="w",
                         incident_id=8)
    assert (a.key, b.key, a.evidence, a.dag, a.task) == ("failure:3", "incident:8", ["a", "b"], "d", "t")


# ---------------------------------------------------------------- the CLI

def test_notify_test_sends_a_test_message_and_says_what_each_channel_did(hook, monkeypatch, capsys):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack,webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", hook.url + "/slack")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url + "/hook")
    assert cli.main(["notify", "test"]) == 0
    out = " ".join(capsys.readouterr().out.split())
    assert "slack sent: HTTP 200" in out and "webhook sent: HTTP 200" in out
    assert [r["path"] for r in hook.requests] == ["/slack", "/hook"]
    assert "test message" in hook.json(0)["text"] and hook.json(1)["event"] == "test"
    hook.status = 500
    assert cli.main(["notify", "test", "--channel", "slack"]) == 1
    assert "slack failed: HTTP 500" in " ".join(capsys.readouterr().out.split())


def test_notify_test_without_channels_says_how_to_configure_them(capsys):
    assert cli.main(["notify", "test"]) == 0
    assert "REMEDIATOR_NOTIFY=slack,webhook" in capsys.readouterr().out


# ---------------------------------------------------------------- in the flow

@pytest.fixture
def configured(hook, monkeypatch, memory):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    return hook


def test_an_escalation_is_told_once_with_the_reason_and_the_evidence(world, configured):
    _, _, d = world["play"]("job", "r1", {1: "path_not_found"},
                            workflow_id="dag", task_id="task", scheduler="airflow:t")
    assert d.action == "escalate"
    [req] = configured.requests
    body = configured.json()
    assert (body["event"], body["error_type"], body["dag"], body["task"], body["run"]) == (
        "escalate", "source_missing", "dag", "task", "r1")
    assert body["failure_id"] == d.failure_id and body["decision_id"] == d.decision_id
    assert body["why"] and body["evidence"]
    core.judge(RunIdentity("job", "r1", 1, scheduler="airflow:t", workflow_id="dag",
                           task_id="task"), log=lambda m: None, jev_client=None)
    assert len(configured.requests) == 1                      # judged twice, told once


def test_a_held_rerun_is_told_as_held(world, configured):
    world["ledger"].declare(RunIdentity("orders", "r1", 1, scheduler="test"), "lake.sales.orders",
                            "no")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == "escalate"
    assert configured.json()["event"] == "held" and "re-run" in configured.json()["why"]
    assert configured.json()["next_step"].startswith("The job's outputs are not declared safe")


def test_a_retry_tells_nobody(world, configured):
    world["ledger"].declare(RunIdentity("orders", "r1", 1, scheduler="test"), "lake.sales.orders",
                            "yes")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict", 2: None})
    assert d is None                                   # the second attempt completed
    assert configured.requests == []


def test_a_notifier_that_fails_never_changes_the_decision(world, hook, monkeypatch, memory):
    """The same failure, with every channel down and with none configured."""
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "slack,webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_SLACK_URL", "http://127.0.0.1:9/x")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    hook.status = 500
    monkeypatch.setenv("REMEDIATOR_NOTIFY_TIMEOUT_S", "1")
    _, _, down = world["play"]("job", "r1", {1: "path_not_found"})
    monkeypatch.delenv("REMEDIATOR_NOTIFY")
    _, _, none = world["play"]("job", "r2", {1: "path_not_found"})
    assert (down.action, down.reason, down.retry) == (none.action, none.reason, none.retry)
    assert [r["status"] for r in memory if r["channel"] == "slack"] == ["failed"]
    assert any("not delivered" in line for line in world["log"])


def test_a_notifier_that_raises_is_swallowed(world, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("boom")
    monkeypatch.setattr(notify, "notify", boom)
    _, _, d = world["play"]("job", "r1", {1: "path_not_found"})
    assert d.action == "escalate" and any("notification skipped" in l for l in world["log"])


def test_observing_tells_nobody(world, configured, evidence, monkeypatch):
    from remediator import jobtypes
    from tests.conftest import FixtureJobType
    jt = FixtureJobType(evidence, {1: "path_not_found"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("job", "w", 1, scheduler="test")
    jt.submit(run, {})
    core.observe(run, log=lambda m: None)
    assert configured.requests == []


def test_a_failure_that_only_reports_another_tasks_failure_tells_nobody(hook, monkeypatch, memory):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    run = RunIdentity("j", "r1", 1, scheduler="airflow:x", workflow_id="d", task_id="t")
    cls = {"error_code": "upstream_failure_reported", "failure_mode": "x"}
    row = {"decision_id": 1}
    args = (None, run, cls, row, 1, "escalate", "an upstream task failed", None, None, None,
            lambda m: None)
    core._tell(*args, own_alert=False)
    assert hook.requests == []
    core._tell(*args, own_alert=True)
    assert len(hook.requests) == 1
    # in an incident it is the incident's message, whoever the failure is
    core._tell(None, run, cls, row, 2, "escalate", "w", None,
               {"incident_id": 5, "alert": False, "members": 2, "head": "incident 5"}, None,
               lambda m: None, own_alert=False)
    assert hook.json()["incident_id"] == 5
