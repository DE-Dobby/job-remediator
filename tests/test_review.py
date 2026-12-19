"""A notification is a request for review. It cannot attest to recovery."""
import json
import os
import secrets
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest
import yaml

from remediator import cli, config, core, dispatch, ledger, notify, review
from tests.test_flow_db import db  # noqa: F401
from tests.test_rerun_race_db import DAG, RUN, TASK, airflow, reviewed  # noqa: F401


def test_draft_keeps_conflicts_unknown_and_blocks_loading(tmp_path, capsys):
    plan = tmp_path / "events"
    body = json.dumps({"physicalPlanDescription": "AppendData IcebergWrite(table=db.out)"})
    body += "\nMergeRows relation=db.out\nAppendData table=db.audit\nAppendData ???"
    body += "\nInsertIntoHadoopFsRelationCommand s3a://user@bucket/path?param=omit, true"
    plan.write_text(body)
    assert cli.main(["draft-outputs", str(plan), "--scheduler", "test", "--workflow", DAG,
                     "--task", TASK]) == 0
    assert plan.read_text() == body
    text = capsys.readouterr().out
    assert "omit" not in text and "user@" not in text
    doc = yaml.safe_load(text)
    job = doc["jobs"][0]
    assert job["external_writes"] == "unknown" and doc["unresolved_lines"] == [4]
    out, audit, path = job["outputs"]
    assert len(out["evidence"]) == 2 and out["write_mode"] == "unknown"
    assert audit["write_mode"] == "append" and path["identifier"] == "s3a://bucket/path"
    assert all(o["rerun_safe"] == "unknown" for o in job["outputs"])
    draft = tmp_path / "draft"
    draft.write_text(text)
    with pytest.raises(ValueError, match="review"):
        cli.load_outputs(draft)


def test_disabled_by_default(monkeypatch):
    monkeypatch.delenv("REMEDIATOR_REVIEW_URL", raising=False)
    ev = notify.sample_event()
    assert review.issue(None, ev) == {}
    assert "actions" not in notify.webhook_payload(ev) and "blocks" not in notify.slack_payload(ev)


requires_db = pytest.mark.skipif(not os.getenv("REMEDIATOR_TEST_DSN"), reason="needs Postgres")


@pytest.fixture
def held(db, reviewed, monkeypatch, request):
    if getattr(request, "param", None) == "unknown":
        ledger.sync_outputs(db["conn"], [
            dict(scheduler="airflow:test", workflow_id=DAG, task_id=TASK,
                 external_writes="unknown",
                 outputs=[dict(kind="path", identifier="local/out", rerun_safe="yes",
                               commit_check="check")])])
    monkeypatch.setattr(config, "SCHEDULER", "airflow:test")
    key = secrets.token_urlsafe()
    monkeypatch.setenv("REMEDIATOR_REVIEW_URL", "https://review.invalid")
    monkeypatch.setenv("REMEDIATOR_REVIEW_ACTORS", json.dumps({"reviewer": key}))
    _, decision = db["play"]("job", RUN, {1: "ansi_error"}, scheduler=config.SCHEDULER,
                             workflow_id=DAG, task_id=TASK)
    assert decision.action == "escalate"
    run = core.RunIdentity("job", RUN, 1, scheduler=config.SCHEDULER, workflow_id=DAG,
                           task_id=TASK)
    ev = notify.event_for("held", run=run, cls={}, failure_id=decision.failure_id,
                          decision_id=decision.decision_id, why=decision.reason)
    ev.actions = review.issue(db["conn"], ev)
    assert len(notify.slack_payload(ev)["blocks"][1]["elements"]) == 3
    links = notify.webhook_payload(ev)["actions"]

    def send(purpose="approve", actor="reviewer", link=None):
        with closing(ledger.connect()) as conn:
            return review.submit(conn, purpose, links[link or purpose].split("/")[-1], actor, key)
    return send


@requires_db
@pytest.mark.parametrize("held", ["unknown"], indirect=True)
def test_approval_and_empty_snapshot_do_not_resolve_external_writes(db, held, airflow, monkeypatch):
    from remediator import commit_check
    checks = []

    def empty(outputs, facts):
        checks.append(outputs)
        return commit_check.NOT_COMMITTED, "nothing visible yet"

    monkeypatch.setattr(commit_check, "ask_all", empty)
    assert not held().startswith("re-run:")
    assert len(checks) == 1
    assert held() == "Unavailable"
    assert airflow.clears == 0
    assert db["q"]("SELECT allowed FROM dispatch_audit") == [(False,)]


@requires_db
def test_feedback_and_concurrent_approval_are_independent(db, held, airflow):
    assert held(actor="stranger") == "Unauthorized"
    assert held(link="appropriate") == "Unavailable"
    assert held("appropriate") == "Feedback recorded"
    assert held("inappropriate") == "Unavailable"
    assert airflow.clears == 0
    with ThreadPoolExecutor(5) as pool:
        results = list(pool.map(lambda _: held(), range(5)))
    assert sum(r.startswith("re-run:") for r in results) == airflow.clears == 1
    assert db["q"]("SELECT status FROM outcome") == [("not_run",)]
    assert db["q"]("SELECT count(*) FROM review_action WHERE actor='reviewer'") == [(2,)]


@requires_db
@pytest.mark.parametrize("block", ["expired", "pause", "moved", "changed", "lost", "budget"])
def test_approval_holds(db, held, airflow, monkeypatch, block):
    if block == "expired":
        db["q"]("UPDATE review_action SET expires_at=now() RETURNING 1")
    if block == "pause":
        ledger.add_pause(db["conn"], "global", "", "test", "test")
    if block == "moved":
        airflow.try_number = 2
    if block == "changed":
        ledger.sync_outputs(db["conn"], [])
    if block == "lost":
        monkeypatch.setattr(dispatch.jobtypes, "get", lambda _: None)
    if block == "budget":
        monkeypatch.setattr(config, "MAX_ASIS_RETRIES", 0)
    assert not held().startswith("re-run:")
    assert held() == "Unavailable"
    assert airflow.clears == 0
    if block != "expired":
        assert db["q"]("SELECT allowed FROM dispatch_audit") == [(False,)]


def test_nested_spark_events_keep_the_source_line():
    from remediator.draft import draft
    event = {"sparkPlanInfo": {"nodeName": "Root", "children": [
        {"nodeName": "OverwritePartitionsDynamic", "simpleString": "table=db.sales"}]}}
    doc = draft(["{incomplete", json.dumps(event)], "test", "daily", "publish")
    assert doc["unresolved_lines"] == [1]
    [output] = doc["jobs"][0]["outputs"]
    assert output["write_mode"] == "overwrite_partition"
    assert output["evidence"][0]["line"] == 2


@requires_db
def test_loopback_webhook_preview_and_explicit_confirmation(db, reviewed, airflow, hook, monkeypatch):
    import http.server
    import threading
    import urllib.parse
    import urllib.request

    server = http.server.HTTPServer(("127.0.0.1", 0), review.Handler)
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    origin = f"http://127.0.0.1:{server.server_port}"
    try:
        key = secrets.token_urlsafe()
        monkeypatch.setenv("REMEDIATOR_REVIEW_URL", origin)
        monkeypatch.setenv("REMEDIATOR_REVIEW_ACTORS", json.dumps({"reviewer": key}))
        monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
        monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
        db["play"]("job", RUN, {1: "ansi_error"}, scheduler=config.SCHEDULER,
                   workflow_id=DAG, task_id=TASK)
        message = hook.json()
        assert key not in json.dumps(message)
        link = message["actions"]["approve"]
        with urllib.request.urlopen(link) as response:
            assert b"Approve one retry" in response.read()
        body = urllib.parse.urlencode(dict(actor="reviewer", key=key, confirm="approve")).encode()
        with pytest.raises(urllib.error.HTTPError) as blocked:
            urllib.request.urlopen(link, data=body)
        assert blocked.value.code == 403 and airflow.clears == 0
        req = urllib.request.Request(link, data=body, headers={"Origin": origin})
        with urllib.request.urlopen(req) as response:
            assert b"cleared 1" in response.read()
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(req)
        assert airflow.clears == 1
    finally:
        server.shutdown()
        server.server_close()
