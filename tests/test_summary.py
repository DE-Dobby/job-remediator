"""The daily summary (docs/daily-summary.md)."""
import http.server
import json
import threading
import urllib.request

import pytest

from remediator import core, ledger, summary
from tests.conftest import REAL_URLOPEN
from tests.postgres import q


@pytest.fixture
def hook(monkeypatch):
    """A local stand-in for a webhook: what it received; set `status` to break it."""
    got = {"bodies": [], "status": 200}
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)   # only local servers here

    class H(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["content-length"]))
            if got["status"] == 200:
                got["bodies"].append(json.loads(body))
            self.send_response(got["status"])
            self.end_headers()

        def log_message(self, *a):
            pass
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL",
                       f"http://127.0.0.1:{server.server_address[1]}/hook")
    monkeypatch.delenv("REMEDIATOR_NOTIFY_WEBHOOK_SECRET", raising=False)
    yield got
    server.shutdown()
    server.server_close()


def _failure(db, task, state_code="db_unavailable", run="r1"):
    """One stored failure with its decision, as a judgment leaves them."""
    conn = db["conn"]
    identity = core.RunIdentity(task, run, 1, scheduler=summary.config.SCHEDULER,
                                workflow_id="etl", task_id=task)
    ids = ledger.ensure_run(conn, identity)
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO failures (app_name, unit_uid, job_id, job_run_id, error_code)
                       VALUES (%s, %s, %s, %s, %s) RETURNING failure_id""",
                    (f"{task}-{run}", f"{task}-{run}", ids.job_id, ids.job_run_id, state_code))
        fid = cur.fetchone()[0]
        cur.execute("""INSERT INTO decision (failure_id, action, decided_by, mode, reason,
                                             airflow_decides)
                       VALUES (%s, 'escalate', 'rule', 'shadow', 'a cap', true)""", (fid,))
    conn.commit()
    return ids.job_run_id


def _states(by_task):
    return lambda items: {i["job_run_id"]: by_task[i["task"]] for i in items
                          if i["task"] in by_task}


def test_nothing_failed_sends_nothing(db, hook):
    assert summary.send(_states({})) == {"log": "nothing", "webhook": "nothing"}
    assert not hook["bodies"] and not q(db["conn"], "SELECT * FROM summary")


def test_recovered_means_success_and_what_needs_a_person_comes_first(db, hook):
    for task in ("a_ok", "b_failed", "c_running", "d_unasked"):
        _failure(db, task)
    with db["conn"].cursor() as cur:
        cur.execute("""INSERT INTO recovery (job_run_id, try_number, runs, deadline, state)
                       SELECT job_run_id, 1, 3, now(), 'recovered' FROM job_run r
                       JOIN job j USING (job_id) WHERE j.task_id = 'a_ok'""")
    db["conn"].commit()
    summary.send(_states({"a_ok": "success", "b_failed": "failed",
                          "c_running": "up_for_reschedule"}))
    [body] = hook["bodies"]
    assert body["title"] == "4 failed, 1 recovered, 1 needs you, 1 still running, 1 unknown"
    assert [f["task"] for f in body["failures"]] == ["b_failed", "d_unasked", "c_running", "a_ok"]
    assert body["counts"]["recovered_by_tool"] == 1
    assert body["failures"][0]["cause"] == "a database did not accept the connection"
    assert body["failures"][0]["done"] == "Airflow's own retries; tool did nothing"
    assert "3 late run(s)" in body["failures"][3]["done"]


def test_a_failure_is_told_once_and_an_undecided_one_again(db, hook):
    _failure(db, "done")
    _failure(db, "waiting")
    states = {"done": "success", "waiting": "running"}
    summary.send(_states(states))
    assert summary.send(_states(states))["webhook"] == "sent"
    assert [f["task"] for f in hook["bodies"][1]["failures"]] == ["waiting"]
    states["waiting"] = "success"
    summary.send(_states(states))
    assert hook["bodies"][2]["title"] == "1 failed, 1 recovered, 0 need you"
    assert summary.send(_states(states))["webhook"] == "nothing"


def test_a_channel_that_is_down_gets_it_later_and_the_others_not_twice(db, hook):
    _failure(db, "a")
    hook["status"] = 503
    got = summary.send(_states({"a": "failed"}))
    assert got == {"log": "sent", "webhook": "failed: HTTP 503"}
    hook["status"] = 200
    _failure(db, "b")
    got = summary.send(_states({"a": "failed", "b": "failed"}))
    assert got == {"log": "sent", "webhook": "sent"}
    assert [f["task"] for f in hook["bodies"][0]["failures"]] == ["a", "b"]
    log_rows = q(db["conn"], "SELECT count(*) FROM summary WHERE channel = 'log'")
    assert log_rows == [(2,)]


def test_a_period_somebody_is_sending_is_not_sent_again(db, hook):
    _failure(db, "a")
    with db["conn"].cursor() as cur:
        cur.execute("""INSERT INTO summary (channel, period_start, period_end, status)
                       VALUES ('webhook', now() - interval '1 hour', now(), 'sent'),
                              ('webhook', now(), now(), 'sending')""")
    db["conn"].commit()
    _failure(db, "b")
    assert summary.send(_states({"a": "failed", "b": "failed"}))["webhook"] == "busy"
    assert not hook["bodies"]


def test_states_that_cannot_be_asked_are_said_not_guessed(db, hook):
    _failure(db, "a")

    def down(items):
        raise RuntimeError("no api")
    summary.send(down)
    assert hook["bodies"][0]["title"] == "1 failed, 0 recovered, 0 need you, 1 unknown"


def test_a_channel_that_never_delivered_keeps_its_first_period(db, hook):
    _failure(db, "a")
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE failures SET collected_at = now() - interval '2 days'")
        cur.execute("""INSERT INTO summary (channel, period_start, period_end, status)
                       VALUES ('webhook', now() - interval '3 days', now() - interval '2 days',
                               'failed')""")
    db["conn"].commit()
    assert summary.send(_states({"a": "failed"}))["webhook"] == "sent"
    assert [f["task"] for f in hook["bodies"][0]["failures"]] == ["a"]
