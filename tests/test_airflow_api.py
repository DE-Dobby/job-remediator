"""Task logs read over Airflow's REST API (jobtypes/airflow_api.py), against a fake
Airflow served from this process. The answers have the shape Airflow 3.3 gives: checked
once by hand against a local Airflow, never against anyone's deployment. The log records
are the hand-written fixtures of tests/fixtures/task_logs/.
"""
import http.server
import json
import pathlib
import threading
import urllib.parse
import urllib.request

import pytest

from remediator import cli, config, core, jobtypes
from remediator.errors import JobNotFound
from remediator.jobtypes import airflow_api, airflow_task, tasklog
from remediator.jobtypes import spark

_URLOPEN = urllib.request.urlopen      # the real one; conftest blocks it in every test
LOGS = pathlib.Path(__file__).parent / "fixtures" / "task_logs"
RUN = "scheduled__2026-01-01T00:00:00+00:00"
HEADER = [{"event": "::group::Log message source details"},
          {"event": "/opt/airflow/logs/x/attempt=1.log"}, {"event": "::endgroup::"}]


def _records(fixture):
    return [json.loads(line) for line in (LOGS / f"{fixture}.log").read_text().splitlines()]


class FakeAirflow:
    """What the fake server knows and what it was asked.

    tries: {(dag, run, task, map_index): {try_number: (state, fixture)}}
    """

    def __init__(self):
        self.tries, self.requests, self.page_size = {}, [], None
        self.users = {"viewer": "pw"}
        self.tokens = {"jwt-1"}
        self.fail_with = None              # an HTTP status every /api/v2 request gets

    def add(self, fixture, task="check", attempt=1, dag="demo_check", run=RUN, state="failed",
            map_index=-1):
        self.tries.setdefault((dag, run, task, map_index), {})[attempt] = (state, fixture)
        return tasklog.unit_path(dag, run, task, map_index, attempt)


def _handler(fake):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            fake.requests.append(("POST", self.path))
            if self.path == "/auth/token" and fake.users.get(body.get("username")) == body.get("password"):
                return self._send(201, {"access_token": "jwt-1"})
            self._send(401, {"detail": "Invalid credentials"})

        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            q = urllib.parse.parse_qs(url.query)
            parts = [urllib.parse.unquote(p) for p in url.path.split("/")]
            fake.requests.append(("GET", url.path, q))
            if fake.fail_with:
                return self._send(fake.fail_with, {"detail": "no"})
            if self.headers.get("Authorization", "")[7:] not in fake.tokens:
                return self._send(403, {"detail": "Forbidden"})
            # /api/v2/dags/{dag}/dagRuns/{run}/taskInstances[/{task}[/{map}]/(logs/{try}|tries)]
            dag, run, rest = parts[4], parts[6], parts[8:]
            if not rest:                                         # the list
                rows = [{"dag_id": d, "dag_run_id": r, "task_id": t, "map_index": m,
                         "try_number": max(tries), "state": tries[max(tries)][0]}
                        for (d, r, t, m), tries in sorted(fake.tries.items())
                        if dag in ("~", d) and tries[max(tries)][0] in q.get("state", [])]
                off, lim = int(q["offset"][0]), int(q["limit"][0])
                return self._send(200, {"task_instances": rows[off:off + (fake.page_size or lim)],
                                        "total_entries": len(rows)})
            if rest[-1] == "tries":
                m = int(rest[1]) if len(rest) == 3 else -1
                tries = fake.tries.get((dag, run, rest[0], m))
                if tries is None:
                    return self._send(404, {"detail": "TaskInstance not found"})
                return self._send(200, {"task_instances": [
                    {"try_number": n, "state": s} for n, (s, _) in sorted(tries.items())],
                    "total_entries": len(tries)})
            tries = fake.tries.get((dag, run, rest[0], int(q.get("map_index", ["-1"])[0])), {})
            if int(rest[2]) not in tries:
                return self._send(404, {"detail": "TaskInstance not found"})
            recs = HEADER + _records(tries[int(rest[2])][1])
            if not fake.page_size:
                return self._send(200, {"content": recs, "continuation_token": None})
            at = int(q.get("token", ["0"])[0])
            nxt = at + fake.page_size
            self._send(200, {"content": recs[at:nxt],
                             "continuation_token": str(nxt) if nxt < len(recs) else None})
    return Handler


@pytest.fixture
def airflow(monkeypatch):
    """A fake Airflow on a local port, with the remediator pointed at it."""
    fake = FakeAirflow()
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _handler(fake))
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    def loopback_only(req, *args, **kw):
        host = urllib.parse.urlsplit(req.full_url).hostname
        assert host == "127.0.0.1", f"a test tried to reach {host}"
        return _URLOPEN(req, *args, **kw)
    monkeypatch.setattr(urllib.request, "urlopen", loopback_only)
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "api")
    monkeypatch.setattr(config, "AIRFLOW_API_URL", f"http://127.0.0.1:{server.server_port}/")
    monkeypatch.setattr(config, "AIRFLOW_API_TIMEOUT_S", 2.0)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "jwt-1")
    monkeypatch.delenv("REMEDIATOR_AIRFLOW_API_USER", raising=False)
    monkeypatch.delenv("REMEDIATOR_AIRFLOW_API_PASSWORD", raising=False)
    airflow_api._logs.clear()
    airflow_api._token.clear()
    yield fake
    server.shutdown()
    server.server_close()
    airflow_api._logs.clear()
    airflow_api._token.clear()


def _run(name, job_type="airflow_task"):
    i = tasklog.parse_path(name)
    return core.RunIdentity(i["task_id"], i["run_id"], i["attempt"], job_type=job_type,
                            scheduler="airflow:test", workflow_id=i["dag_id"],
                            task_id=i["task_id"], map_index=i["map_index"])


# ---------------------------------------------------------------- one attempt's log

def test_the_log_read_over_the_api_gives_the_same_evidence_as_the_file(airflow, tmp_path, monkeypatch):
    name = airflow.add("plain/connection_refused")
    over_api = airflow_task.JOB_TYPE.collect(name)
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    (tmp_path / name).parent.mkdir(parents=True)
    (tmp_path / name).write_text((LOGS / "plain/connection_refused.log").read_text())
    assert over_api == airflow_task.JOB_TYPE.collect(name)
    assert over_api["resource"]["key"] == "endpoint:10.0.0.5:9100"


def test_the_request_is_a_get_of_the_attempts_log_with_the_token(airflow):
    name = airflow.add("plain/permission_denied", task="read file", map_index=2, attempt=3)
    assert airflow_task.JOB_TYPE.find(_run(name)) == name
    [(method, path, q)] = airflow.requests
    assert (method, path) == ("GET", "/api/v2/dags/demo_check/dagRuns/scheduled__2026-01-01T00%3A00"
                                     "%3A00%2B00%3A00/taskInstances/read%20file/logs/3")
    assert q == {"full_content": ["true"], "map_index": ["2"]}
    airflow_task.JOB_TYPE.collect(name)                 # read once more: no second request
    assert len(airflow.requests) == 1


def test_a_log_in_pages_is_followed_to_its_end(airflow):
    name = airflow.add("guard_candidate_cap", dag="demo_maintain", task="orphans")
    airflow.page_size = 4
    recs = tasklog.read(name)
    assert recs == HEADER + _records("guard_candidate_cap")
    tokens = [q.get("token") for _, _, q in airflow.requests]
    assert tokens == [None, ["4"], ["8"], ["12"]]


def test_paging_stops_at_the_page_cap_and_on_a_repeated_token(airflow, monkeypatch):
    name = airflow.add("guard_candidate_cap")
    airflow.page_size = 1
    monkeypatch.setattr(config, "AIRFLOW_API_MAX_PAGES", 3)
    assert len(tasklog.read(name)) == 3
    airflow_api._logs.clear()
    monkeypatch.setattr(config, "AIRFLOW_API_MAX_PAGES", 50)
    stuck = {"content": [{"event": "x"}], "continuation_token": "same"}
    monkeypatch.setattr(airflow_api, "get", lambda path, params=None: stuck)
    assert len(tasklog.read(name)) == 2                 # the token came back unchanged


def test_a_missing_log_is_not_found_not_an_error(airflow):
    name = airflow.add("plain/permission_denied")
    gone = name.replace("attempt=1", "attempt=2")
    assert airflow_task.JOB_TYPE.find(_run(gone)) is None
    with pytest.raises(JobNotFound, match="no log"):
        airflow_task.JOB_TYPE.collect(gone)
    with pytest.raises(JobNotFound):
        tasklog.read("not/a/log/path")
    d = core.judge(_run(gone), log=lambda m: None, jev_client=None)
    assert (d.retry, d.failure_id) == (False, None) and "no airflow_task job found" in d.reason


# ---------------------------------------------------------------- credentials and errors

def test_a_user_and_password_are_exchanged_for_a_token_once(airflow, monkeypatch):
    monkeypatch.delenv("REMEDIATOR_AIRFLOW_API_TOKEN")
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_USER", "viewer")
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_PASSWORD", "pw")
    for fixture in ("plain/permission_denied", "plain/api_refused"):
        tasklog.read(airflow.add(fixture, task=fixture[6:]))
    assert [r[:2] for r in airflow.requests if r[0] == "POST"] == [("POST", "/auth/token")]
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_PASSWORD", "wrong")
    airflow_api._token.clear()
    with pytest.raises(airflow_api.AirflowApiError, match="refused the user and password"):
        tasklog.read(airflow.add("plain/http_read_timeout", task="t"))


def test_refused_missing_and_failing_answers_are_named(airflow, monkeypatch):
    name = airflow.add("plain/permission_denied")
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "expired")
    with pytest.raises(airflow_api.AirflowApiError, match="refused the credentials .HTTP 403"):
        tasklog.read(name)
    monkeypatch.delenv("REMEDIATOR_AIRFLOW_API_TOKEN")
    with pytest.raises(airflow_api.AirflowApiError, match="no Airflow API credentials"):
        tasklog.read(name)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "jwt-1")
    airflow.fail_with = 500
    with pytest.raises(airflow_api.AirflowApiError, match="HTTP 500"):
        tasklog.read(name)
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")
    with pytest.raises(RuntimeError, match="REMEDIATOR_AIRFLOW_API_URL"):
        tasklog.read(name)


def test_an_unreachable_or_silent_server_is_an_error_not_a_hang(airflow, monkeypatch):
    name = airflow.add("plain/permission_denied")
    import socket
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(1)                                    # accepts, never answers
    monkeypatch.setattr(config, "AIRFLOW_API_TIMEOUT_S", 0.3)
    monkeypatch.setattr(config, "AIRFLOW_API_URL", f"http://127.0.0.1:{silent.getsockname()[1]}")
    with pytest.raises(airflow_api.AirflowApiError, match="not reachable"):
        tasklog.read(name)
    port = silent.getsockname()[1]
    silent.close()
    monkeypatch.setattr(config, "AIRFLOW_API_URL", f"http://127.0.0.1:{port}")
    with pytest.raises(airflow_api.AirflowApiError, match="not reachable"):
        tasklog.read(name)


# ---------------------------------------------------------------- which attempts failed

def test_failed_units_are_every_failed_try_of_failed_task_instances(airflow):
    a1 = airflow.add("plain/connection_refused", attempt=1)
    a2 = airflow.add("plain/connection_refused", attempt=2)
    airflow.add("plain/not_failed", task="ok", state="success")
    retried = airflow.add("plain/api_refused", task="flaky", attempt=1)
    airflow.add("plain/not_failed", task="flaky", attempt=2, state="success")   # recovered
    waiting = airflow.add("plain/http_read_timeout", task="waiting", state="up_for_retry")
    other = airflow.add("plain/permission_denied", dag="other_dag", map_index=1)
    assert tasklog.failed_units() == sorted([a1, a2, waiting, other])
    assert retried not in tasklog.failed_units()        # its last try succeeded: not listed
    assert tasklog.failed_units(["other_dag"]) == [other]
    listing = [r for r in airflow.requests if r[1].endswith("/taskInstances")][0]
    assert listing[2]["state"] == ["failed", "up_for_retry"]


def test_the_list_is_read_page_by_page_and_since_is_passed_on(airflow):
    names = [airflow.add("plain/permission_denied", task=f"t{n}") for n in range(5)]
    airflow.page_size = 2
    assert tasklog.failed_units(since="2026-01-01T00:00:00Z") == sorted(names)
    lists = [q for _, path, q in airflow.requests if path.endswith("/taskInstances")]
    assert [q["offset"] for q in lists] == [["0"], ["2"], ["4"]]
    assert all(q["start_date_gte"] == ["2026-01-01T00:00:00Z"] for q in lists)


# ---------------------------------------------------------------- through the job types

def test_spark_collector_airflow_api_reads_the_task_log_over_the_api(airflow, monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_api")
    name = airflow.add("guard_candidate_cap", dag="demo_maintain", task="orphans")
    assert spark.source() is spark.airflow_log and tasklog.source() == "api"
    ev = spark.JOB_TYPE.collect(spark.JOB_TYPE.find(_run(name, "spark")))
    assert spark.JOB_TYPE.classify(ev)["error_code"] == "maintenance_guard"
    assert ev["task"]["submits"] == [{"name": "orphan-dry", "rc": 0, "seconds": 121}]


def test_observe_runs_over_the_api(airflow, world, monkeypatch):
    monkeypatch.setattr(jobtypes, "get", lambda name: airflow_task.JOB_TYPE)
    for n in (1, 2):
        name = airflow.add("plain/permission_denied", attempt=n)
        assert core.observe(_run(name), log=lambda m: None) is None
    assert [(d["action"], d["mode"]) for d in world["ledger"].decisions] == [
        ("escalate", "observe")] * 2


def test_an_unknown_log_source_is_refused(monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "ftp")
    with pytest.raises(ValueError, match="dir or api"):
        tasklog.failed_units()


def test_the_cli_reports_an_api_error_without_a_traceback(airflow, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "expired")
    with pytest.raises(SystemExit, match="refused the credentials"):
        cli.main(["--job-type", "airflow_task", "observe"])
