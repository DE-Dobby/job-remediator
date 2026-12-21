"""`remediator report` and `remediator doctor` against a real Postgres (see test_ledger_db.py
for how to point the tests at one), with a fake Airflow API and History Server for doctor."""
import json
import threading
import urllib.parse
import urllib.request

import pytest

from remediator import cli, config, core, dbinit, doctor, ledger, report
from tests.conftest import REAL_URLOPEN
from tests.postgres import DSN

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("REMEDIATOR_NOTIFY", "REMEDIATOR_AIRFLOW_API_TOKEN", "REMEDIATOR_AIRFLOW_API_USER",
                 "REMEDIATOR_AIRFLOW_API_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", "/nonexistent/.env")


def played(db):
    """A few runs: an adjust that worked, a re-run that failed again, an escalation by the
    rule, and a re-run held because the job's outputs are not declared."""
    db["play"]("partitions_8", "r1", {1: "partitions_8", 2: None})
    db["play"]("partitions_8", "r2", {1: "partitions_8", 2: "partitions_8", 3: None})
    db["play"]("ansi_error", "r3", {1: "ansi_error"})


def test_the_report_counts_what_was_decided_and_why(db):
    played(db)
    data = report.collect(db["conn"], days=1)
    assert data["failures"] == 4 and data["jobs"] == 2
    assert {(d["action"], d["observed"]): d["n"] for d in data["decisions"]} == {
        ("adjust", False): 3, ("escalate", False): 1}
    assert {r["error_code"]: (r["n"], r["rerun"], r["escalated"]) for r in data["by_error_type"]} \
        == {"skew_partition": (3, 3, 0), "non_resource": (1, 0, 1)}
    assert data["escalated_by_rule"] == 1 and data["blocks"] == []
    r = data["rerun_results"]
    assert (r["succeeded"], r["failed_same"]) == (2, 1) and r["success_rate"] == pytest.approx(0.667, abs=1e-3)
    text = report.format_text(data)
    assert "re-run success rate: 67%" in text and "skew_partition" in text
    assert "jobs that failed and have no declared outputs" in text
    assert "partitions_8" in text and "ansi_error" in text      # nothing is declared in this schema


def test_the_report_shows_blocks_with_their_reasons_and_the_pause(db, monkeypatch):
    ledger.add_pause(db["conn"], "global", "", "maintenance", "kim")
    db["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    data = report.collect(db["conn"], days=1)
    [block] = data["blocks"]
    assert block["n"] == 1 and block["reason"].startswith("paused (global): maintenance")
    text = report.format_text(data)
    assert "blocks (a rule would have re-run it, something stopped it):" in text
    assert "1 active pause(s)" in text and "maintenance" in text
    assert json.loads(report.to_json(data))["blocks"][0]["n"] == 1


def test_observed_decisions_are_marked_and_not_counted_as_re_runs(db, monkeypatch, evidence):
    from remediator import jobtypes
    from tests.conftest import FixtureJobType
    jt = FixtureJobType(evidence, {1: "skew_agg"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = core.RunIdentity("skew_agg", "w", 1, scheduler="test")
    jt.submit(run, {})
    core.observe(run, log=lambda m: None)
    data = report.collect(db["conn"], days=1)
    assert [(d["action"], d["observed"], d["n"]) for d in data["decisions"]] == [
        ("adjust", True, 1)]
    assert data["rerun_results"]["success_rate"] is None
    assert "not known yet" in report.format_text(data)


def test_an_empty_ledger_says_how_to_start(db):
    assert "Start with REMEDIATOR_POLICY=observe" in report.format_text(
        report.collect(db["conn"], days=7))


def test_the_report_command(db, capsys):
    played(db)
    assert cli.main(["report", "--days", "2"]) == 0
    assert "remediator report: the last 2 day(s)" in capsys.readouterr().out
    assert cli.main(["report", "--json", "--env", "reproduction"]) == 0
    assert json.loads(capsys.readouterr().out)["env"] == "reproduction"


def test_a_failed_job_with_a_declared_output_is_not_listed_as_undeclared(db):
    db["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    ledger.sync_outputs(db["conn"], [{
        "scheduler": "test", "workflow_id": "", "task_id": "skew_agg", "job": "skew_agg",
        "outputs": [{"kind": "path", "identifier": "/tmp/x", "write_mode": "overwrite_partition",
                     "rerun_safe": "yes"}]}])
    assert report.collect(db["conn"], days=1)["jobs_without_declared_outputs"] == []


def test_db_init_records_the_migrations_and_doctor_reads_them(db):
    conn = db["conn"]
    result = dbinit.init(conn)
    names = {r[0] for r in db["q"]("SELECT name FROM schema_migration")}
    assert names == {dbinit.SCHEMA, dbinit.SEED, *result["migrations"]}
    checks, c = doctor.ledger_checks()
    c.close()
    assert [(x.level, x.name) for x in checks] == [("ok", "ledger connection"),
                                                   ("ok", "ledger migrations")]
    # a migration this version has that the database does not
    with conn.cursor() as cur:
        cur.execute("DELETE FROM schema_migration WHERE name LIKE '22-%'")
    conn.commit()
    checks, c = doctor.ledger_checks()
    c.close()
    bad = checks[-1]
    assert bad.level == "FAIL" and "22-ops-migrate-rerun-claim.sql" in bad.detail
    assert "remediator db-init" in bad.fix
    # a database from before versions were recorded
    with conn.cursor() as cur:
        cur.execute("DROP TABLE schema_migration")
    conn.commit()
    checks, c = doctor.ledger_checks()
    c.close()
    assert checks[-1].level == "warn" and "were not recorded" in checks[-1].detail


def test_doctor_says_what_to_do_about_a_ledger_it_cannot_reach(monkeypatch):
    monkeypatch.setattr(ledger, "connect", lambda: (_ for _ in ()).throw(
        __import__("psycopg2").OperationalError("connection refused")))
    checks, conn = doctor.ledger_checks()
    assert conn is None and checks[0].level == "FAIL" and "REMEDIATOR_DB_DSN" in checks[0].fix
    monkeypatch.setattr(ledger, "connect", lambda: (_ for _ in ()).throw(
        RuntimeError("ops database credentials are not set")))
    checks, conn = doctor.ledger_checks()
    assert "REMEDIATOR_DB_PASSWORD" in checks[0].fix


class FakeServices:
    """A History Server and an Airflow API in one local server."""

    def __init__(self, token_ok=True, clear_ok=True):
        import http.server
        outer = self
        self.token_ok, self.clear_ok, self.clears = token_ok, clear_ok, []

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
                if path == "/api/v1/applications":
                    return self._send(200, [])
                if path == "/api/v2/dags":
                    return self._send(200, {"dags": [
                        {"dag_id": "tagged", "tags": [{"name": "remediator"}]},
                        {"dag_id": "plain", "tags": []}]})
                if path.endswith("/tasks"):
                    return self._send(200, {"tasks": [{"task_id": "run"}]})
                self._send(404, {})

            def do_POST(self):                                        # noqa: N802
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
                if self.path == "/auth/token":
                    return self._send(200 if outer.token_ok else 401, {"access_token": "t"})
                if self.path.endswith("/clearTaskInstances"):
                    outer.clears.append(body)
                    return self._send(200 if outer.clear_ok else 403, {"task_instances": []})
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
def services(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)
    svc = FakeServices()
    monkeypatch.setattr(config, "HISTORY_URL", f"{svc.url}/api/v1")
    monkeypatch.setattr(config, "AIRFLOW_API_URL", svc.url)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "t")
    from remediator.jobtypes import airflow_api
    airflow_api._token.clear()
    yield svc
    svc.close()


def by_name(checks):
    return {c.name: c for c in checks}


def test_doctor_is_happy_with_a_working_setup(db, services, monkeypatch, capsys):
    dbinit.init(db["conn"])
    monkeypatch.setattr(config, "POLICY", "observe")
    assert doctor.run() == 0
    out = capsys.readouterr().out
    assert "[ok  ] ledger migrations" in out and "[ok  ] history server" in out
    assert "[ok  ] airflow clear permission" in out
    assert "[ok  ] policy scope: 1 of 2 DAG(s) covered: tagged (observe)" in out
    assert services.clears == [{"dry_run": True, "only_failed": True}]    # nothing is cleared


def test_doctor_names_a_policy_that_covers_nothing_and_a_mode_that_is_a_typo(
        db, services, monkeypatch):
    monkeypatch.setattr(config, "POLICY", "observe")
    monkeypatch.setattr(services, "clears", [])
    airflow, dags = doctor.airflow_checks()
    dags = [{"dag_id": "plain", "tags": []}]
    c = by_name(doctor.policy_checks(dags))["policy scope"]
    assert c.level == "FAIL" and "REMEDIATOR_POLICY_INCLUDE" in c.fix
    monkeypatch.setattr(config, "POLICY", "off")
    monkeypatch.setattr(config, "get", lambda name, default=None: "actt" if name == "REMEDIATOR_POLICY" else default)
    [c] = doctor.policy_checks([])
    assert c.level == "FAIL" and "not a mode" in c.detail and "observe" in c.fix


def test_doctor_explains_missing_and_refused_airflow_credentials(services, monkeypatch):
    monkeypatch.delenv("REMEDIATOR_AIRFLOW_API_TOKEN")
    from remediator.jobtypes import airflow_api
    airflow_api._token.clear()
    checks, _ = doctor.airflow_checks()
    assert checks[0].level == "FAIL" and "REMEDIATOR_AIRFLOW_API_TOKEN" in checks[0].fix
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "t")
    services.clear_ok = False
    checks, _ = doctor.airflow_checks()
    perm = by_name(checks)["airflow clear permission"]
    assert perm.level == "warn" and "edit rights" in perm.fix
    monkeypatch.setattr(config, "JUDGE_MODE", "async")      # the side judge needs it
    checks, _ = doctor.airflow_checks()
    assert by_name(checks)["airflow clear permission"].level == "FAIL"


def test_doctor_without_an_airflow_url(monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")
    monkeypatch.setattr(config, "JUDGE_MODE", "sync")
    monkeypatch.setattr(config, "MANAGED_RETRY", "")
    [c], _ = doctor.airflow_checks()
    assert c.level == "ok" and "not needed" in c.detail     # the in-task path asks nothing
    monkeypatch.setattr(config, "JUDGE_MODE", "async")
    [c], _ = doctor.airflow_checks()
    assert c.level == "FAIL" and "REMEDIATOR_AIRFLOW_API_URL" in c.fix


def test_doctor_warns_when_the_history_server_is_not_there(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)
    monkeypatch.setattr(config, "HISTORY_URL", "http://127.0.0.1:1/api/v1")
    c = doctor.history_check()
    assert c.level == "warn" and "REMEDIATOR_HISTORY_URL" in c.fix


def test_doctor_safety_notes(db, monkeypatch):
    ledger.add_pause(db["conn"], "global", "", "", "kim")
    got = by_name(doctor.safety_checks(db["conn"]))
    assert got["declared outputs"].level == "warn" and "declare-outputs" in got["declared outputs"].fix
    assert got["pause"].level == "FAIL" and got["notifications"].level == "warn"
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    assert by_name(doctor.safety_checks(db["conn"]))["re-run safety"].level == "warn"


def test_the_doctor_command_exits_1_on_a_problem(monkeypatch, capsys):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)
    monkeypatch.setattr(config, "HISTORY_URL", "http://127.0.0.1:1/api/v1")
    monkeypatch.setattr(ledger, "connect", lambda: (_ for _ in ()).throw(
        RuntimeError("no credentials")))
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")
    assert cli.main(["doctor"]) == 1
    out = capsys.readouterr().out
    assert "[FAIL] ledger connection" in out and "problem(s)" in out
