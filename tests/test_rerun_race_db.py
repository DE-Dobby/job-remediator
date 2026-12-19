"""At most one re-run per failed attempt, with several real processes and a real Postgres
(see test_ledger_db.py for how to point the tests at one) and a small fake of Airflow's
API that counts how often a task was cleared.

The races: two or more workers racing for one failure, a person clearing the task in
between, a worker that restarts after it cleared and before it wrote that down, the Airflow
retry policy and the side judge both asking, a scheduler that could not be reached.
"""
import json
import multiprocessing
import os
import threading
import urllib.parse
import urllib.request

import pytest

from remediator import config, core, jobtypes, ledger, rerun_guard, sidejudge
from tests.conftest import REAL_URLOPEN
from tests.test_flow_db import db  # noqa: F401  (the fixture: a migrated schema)

DSN = os.environ.get("REMEDIATOR_TEST_DSN")
pytestmark = [pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set"),
              pytest.mark.usefixtures("reviewed")]
DAG, TASK, RUN = "dag_a", "run", "manual__1"


class FakeAirflow:
    """Task instance state and the clears it was asked for.

    state/try_number: what GET returns. A clear sets the state to 'scheduled' unless
    `stay_failed` (a stale read), or 'failed' again on the next try with `refail`. `down`
    makes the next `down` clears answer HTTP 503 before doing anything.
    """

    def __init__(self):
        import http.server
        self.state, self.try_number, self.clears = "failed", 1, 0
        self.stay_failed = self.refail = False
        self.down = 0
        self.lock = threading.Lock()
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _send(self, code, body):
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):                                         # noqa: N802
                path = urllib.parse.urlparse(self.path).path
                if path.endswith(f"/dagRuns/{RUN}/taskInstances/{TASK}"):
                    with outer.lock:
                        return self._send(200, {"dag_id": DAG, "dag_run_id": RUN,
                                                "task_id": TASK, "map_index": -1,
                                                "state": outer.state,
                                                "try_number": outer.try_number})
                self._send(404, {})

            def do_POST(self):                                        # noqa: N802
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if self.path == "/auth/token":
                    return self._send(200, {"access_token": "t"})
                if self.path.endswith("/clearTaskInstances"):
                    with outer.lock:
                        if outer.down:
                            outer.down -= 1
                            return self._send(503, {})
                        if outer.state != "failed":
                            return self._send(200, {"task_instances": []})
                        outer.clears += 1
                        if outer.refail:
                            outer.try_number += 1
                        elif not outer.stay_failed:
                            outer.state = "scheduled"
                    return self._send(200, {"task_instances": [json.loads(body) and {}]})
                self._send(404, {})

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=lambda: self.server.serve_forever(0.01), daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def airflow(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)   # the guard is for Jev
    fake = FakeAirflow()
    monkeypatch.setattr(config, "AIRFLOW_API_URL", fake.url)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_URL", fake.url)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "t")
    from remediator.jobtypes import airflow_api
    airflow_api._token.clear()
    yield fake
    fake.close()


@pytest.fixture
def reviewed(db, monkeypatch):
    monkeypatch.setattr(config, "SCHEDULER", "airflow:test")
    ledger.sync_outputs(db["conn"], [
        dict(scheduler="airflow:test", workflow_id=DAG, task_id=TASK, external_writes="none",
             outputs=[dict(kind="path", identifier="local/out", rerun_safe="yes")])])


@pytest.fixture
def decided(db):
    """A failed attempt (try 1) of an Airflow task, judged: the decision says re-run."""
    submitted, d = db["play"]("skew_agg", RUN, {1: "skew_agg"}, scheduler="airflow:test",
                              workflow_id=DAG, task_id=TASK)
    assert d.retry
    run = core.RunIdentity("skew_agg", RUN, 1, scheduler="airflow:test", workflow_id=DAG,
                           task_id=TASK)
    return run, d.decision_id


def claims(db):
    return db["q"]("SELECT state, via FROM rerun_claim ORDER BY claim_id")


# ---------------------------------------------------------------- one process

def test_the_re_run_is_made_once_and_claimed(db, airflow, decided):
    run, did = decided
    assert sidejudge._make(run, did, sidejudge.rerun, lambda m: None).startswith("re-run")
    assert airflow.clears == 1 and claims(db) == [("done", "side_judge")]
    # the same decision asked again, the scheduler's view not yet changed (a stale read)
    airflow.state = "failed"
    said = sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert said.startswith("not re-run: re-run already claimed (done)") and airflow.clears == 1


def test_a_person_clearing_the_task_first_means_no_second_re_run(db, airflow, decided):
    run, did = decided
    airflow.state = "queued"                           # a manual clear, and the task started
    said = sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert "is queued, not failed" in said and airflow.clears == 0 and claims(db) == []


def test_a_manual_clear_that_failed_again_is_on_a_later_try(db, airflow, decided):
    """The task was cleared by hand and failed again: it is failed, but it is try 2. The
    old decision was for try 1, so it is not applied to try 2's failure."""
    run, did = decided
    airflow.try_number = 2
    said = sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert "on try 2, the decision was made for try 1" in said
    assert airflow.clears == 0 and claims(db) == []


def test_a_task_instance_that_is_gone_is_not_cleared(db, airflow, decided, monkeypatch):
    run, did = decided
    from remediator.jobtypes import airflow_api
    monkeypatch.setattr(airflow_api, "task_instance", lambda *a: None)
    assert "no longer exists" in sidejudge._make(run, did, sidejudge.rerun, lambda m: None)


def test_an_ambiguous_clear_is_never_replayed(db, airflow, decided):
    run, did = decided
    airflow.down = 1
    with pytest.raises(Exception, match="503"):
        sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert claims(db) == [("refused", "side_judge")] and airflow.clears == 0
    assert "already claimed" in sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert airflow.clears == 0


def test_a_worker_that_died_holding_the_claim_is_not_repeated(db, airflow, decided):
    run, did = decided
    claim_id, why = rerun_guard.claim(run, did, rerun_guard.SIDE_JUDGE)   # ... then it died
    assert claim_id and not why
    said = sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert "already claimed (claimed)" in said and airflow.clears == 0


def test_the_retry_policy_and_the_side_judge_do_not_both_re_run(db, airflow, decided):
    run, did = decided
    assert rerun_guard.claim(run, did, rerun_guard.AIRFLOW_RETRY)[1] is None   # sync mode first
    said = sidejudge._make(run, did, sidejudge.rerun, lambda m: None)
    assert "claimed (claimed) by airflow_retry" in said and airflow.clears == 0
    assert rerun_guard.claim(run, did, rerun_guard.AIRFLOW_RETRY)[1] is not None  # and again


def test_one_claim_per_attempt_even_for_another_decision_of_it(db, airflow, decided):
    run, did = decided
    assert rerun_guard.claim(run, did, rerun_guard.AIRFLOW_RETRY)[1] is None
    # a second decision row for the same try (it cannot happen through judge(); the
    # ledger refuses it all the same)
    [(job_run_id,)] = db["q"]("SELECT job_run_id FROM rerun_claim")
    import psycopg2
    with pytest.raises(psycopg2.errors.UniqueViolation):
        with db["conn"].cursor() as cur:
            cur.execute("""INSERT INTO rerun_claim (decision_id, job_run_id, try_number, via,
                                                    claimed_by)
                           SELECT d.decision_id + 1000, %s, 1, 'side_judge', 'x'
                           FROM decision d WHERE d.decision_id = %s""", (job_run_id, did))
    db["conn"].rollback()


# ---------------------------------------------------------------- several processes

def _race(dsn, schema, run, did, url, barrier, out, ev):
    """One worker process: connect to the ledger, wait for the others, try to re-run."""
    import os as _os
    _os.environ["REMEDIATOR_AIRFLOW_API_URL"] = url
    _os.environ["REMEDIATOR_AIRFLOW_API_TOKEN"] = "t"
    import psycopg2
    from remediator import ledger as led
    from remediator import sidejudge as sj
    from tests.conftest import FixtureJobType
    jt = FixtureJobType(lambda _: ev, {1: "skew_agg"})
    jt.submit(run, {})
    jt.collect = lambda *args, **kwargs: ev
    jobtypes.get = lambda name: jt
    config.ENV = "reproduction"
    config.SCHEDULER = run.scheduler
    led.connect = lambda: psycopg2.connect(dsn, options=f"-c search_path={schema}")
    try:
        barrier.wait(30)
        out.put(sj._make(run, did, sj.rerun, lambda m: None))
    except Exception as exc:                      # noqa: BLE001
        out.put(f"error: {type(exc).__name__}: {exc}")


def race(db, airflow, run, did, n=6):
    ctx = multiprocessing.get_context("spawn")
    barrier, out = ctx.Barrier(n), ctx.Queue()
    jt = jobtypes.get("spark")
    ev = jt.collect(jt.find(run))
    procs = [ctx.Process(target=_race, args=(DSN, db["schema"], run, did, airflow.url,
                                             barrier, out, ev)) for _ in range(n)]
    for p in procs:
        p.start()
    said = [out.get(timeout=120) for _ in procs]
    for p in procs:
        p.join(30)
    return said


@pytest.mark.parametrize("stale_read", [False, True])
def test_workers_racing_for_one_failure_make_one_re_run(db, airflow, decided, stale_read):
    """Six processes judge-and-clear the same failed attempt at the same moment. With
    stay_failed the scheduler keeps answering 'failed, try 1' after a clear (a lagging
    replica): then only the ledger's claim stands between them and six clears."""
    run, did = decided
    airflow.stay_failed = stale_read
    said = race(db, airflow, run, did)
    assert not [s for s in said if s.startswith("error")], said
    assert airflow.clears == 1, said
    assert sum(s.startswith("re-run") for s in said) == 1
    assert all(s.startswith(("re-run", "not re-run")) for s in said)
    assert claims(db) == [("done", "side_judge")]


def test_a_manual_clear_between_the_decision_and_the_race_means_no_re_run(db, airflow, decided):
    run, did = decided
    airflow.state, airflow.try_number = "failed", 2        # cleared by hand, failed again
    said = race(db, airflow, run, did, n=4)
    assert airflow.clears == 0 and all(s.startswith("not re-run") for s in said), said
    assert claims(db) == []


def test_a_restarted_worker_does_not_re_run_what_the_first_one_did(db, airflow, decided):
    """The first worker cleared the task and died before the queue row said so; the
    row is taken again by another process, and the scheduler's view has not moved."""
    run, did = decided
    airflow.stay_failed = True
    first = race(db, airflow, run, did, n=1)
    assert first[0].startswith("re-run")
    again = race(db, airflow, run, did, n=3)
    assert airflow.clears == 1 and all("already claimed" in s for s in again), again


def test_the_whole_side_judge_path_with_a_restart(db, airflow, evidence, monkeypatch):
    """run_once end to end: queued, judged, re-run; the queue row is then put back as if
    the worker had died before saving 'done', and a second pass re-runs nothing."""
    from remediator import jobtypes
    from tests.conftest import FixtureJobType
    jt = FixtureJobType(evidence, {1: "skew_agg", 2: None})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = core.RunIdentity("skew_agg", RUN, 1, scheduler="airflow:test", workflow_id=DAG,
                           task_id=TASK)
    jt.submit(run, core.overrides_for(run, log=lambda m: None))
    core.record_attempt(run, {}, False, log=lambda m: None)
    airflow.stay_failed = True
    sidejudge.enqueue(run, None)
    [done] = sidejudge.run_once(log=lambda m: None)
    assert done["applied"].startswith("re-run") and airflow.clears == 1
    db["q"]("SELECT 1")
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE judge_queue SET state = 'judged', applied = NULL, done_at = NULL")
    db["conn"].commit()
    [again] = sidejudge.run_once(log=lambda m: None)
    assert again["applied"].startswith("not re-run: re-run already claimed")
    assert airflow.clears == 1


@pytest.mark.parametrize("via", [rerun_guard.SIDE_JUDGE, rerun_guard.AIRFLOW_RETRY])
@pytest.mark.parametrize("change", ["committed", "lookup_failure", "late", "undeclared", "new_target"])
def test_every_dispatch_rechecks_after_judgment(db, airflow, monkeypatch, via, change):
    from remediator import commit_check

    output = dict(kind="path", identifier="local/out", rerun_safe="yes", commit_check="check")
    declaration = dict(scheduler="airflow:test", workflow_id=DAG, task_id=TASK,
                       external_writes="none", outputs=[output])
    ledger.sync_outputs(db["conn"], [declaration])
    monkeypatch.setattr(commit_check, "ask_all", lambda *a: (
        commit_check.NOT_COMMITTED, "snapshot empty at judgment"))
    _, d = db["play"]("skew_agg", RUN, {1: "skew_agg"}, scheduler="airflow:test",
                      workflow_id=DAG, task_id=TASK)
    assert d.retry
    run = core.RunIdentity("skew_agg", RUN, 1, scheduler="airflow:test", workflow_id=DAG,
                           task_id=TASK)
    jt = jobtypes.get("spark")
    ev = jt.collect(jt.find(run))
    monkeypatch.setattr(jt, "collect", lambda *args, **kwargs: ev)
    if change == "late":
        ev["writes"] = {"state": "finished", "code": "write_completed"}
    if change == "undeclared":
        ev.setdefault("history", {})["sql_writes"] = [["path", "other"]]
    if change == "new_target":
        declaration["outputs"].append(dict(output, identifier="other"))
        ledger.sync_outputs(db["conn"], [declaration])
    verdict = {"committed": commit_check.COMMITTED, "lookup_failure": commit_check.UNKNOWN}
    monkeypatch.setattr(commit_check, "ask_all", lambda *a: (
        verdict.get(change, commit_check.NOT_COMMITTED), "test check"))
    assert rerun_guard.claim(run, d.decision_id, via)[1]
    assert airflow.clears == 0 and claims(db) == []
    assert db["q"]("SELECT allowed FROM dispatch_audit") == [(False,)]


def test_pause_after_native_retry_decision_stops_task_body(db, airflow, decided):
    pytest.importorskip("airflow")
    from types import SimpleNamespace
    from airflow.sdk.exceptions import AirflowFailException
    from remediator.adapters.airflow import before_retry

    run, did = decided
    airflow.state = "running"
    assert rerun_guard.claim(run, did, rerun_guard.AIRFLOW_RETRY)[0]
    airflow.try_number = 2
    ledger.add_pause(db["conn"], "dag", DAG, "maintenance", "test")
    ti = SimpleNamespace(try_number=2, run_id=RUN, dag_id=DAG, task_id=TASK, map_index=-1)
    with pytest.raises(AirflowFailException, match="paused"):
        before_retry({"ti": ti})
    assert db["q"]("SELECT allowed FROM dispatch_audit ORDER BY checked_at") == [(True,), (False,)]
