"""The kill switch and the budgets against a real Postgres (see test_ledger_db.py for how to
point the tests at one): the pause table, what the counts read, expiry, the trip, and the
commands."""
import dataclasses
import os

import pytest

from remediator import cli, config, core, governor, jobtypes, ledger
from remediator.core import RunIdentity
from tests.conftest import FixtureJobType
from tests.test_flow_db import db  # noqa: F401  (the fixture: a migrated schema)

DSN = os.environ.get("REMEDIATOR_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("REMEDIATOR_NOTIFY", "REMEDIATOR_NOTIFY_MAX_PER_HOUR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", "/nonexistent/.env")


def ex(db, sql):
    with db["conn"].cursor() as cur:
        cur.execute(sql)
    db["conn"].commit()


def cli_out(capsys, *args):
    code = cli.main(list(args))
    return code, capsys.readouterr().out


def test_pause_resume_and_paused_commands(db, capsys):
    assert "nothing is paused" in cli_out(capsys, "paused")[1]
    assert "paused (global)" in cli_out(capsys, "pause", "--reason", "storage outage", "--by", "kim")[1]
    assert "already paused" in cli_out(capsys, "pause")[1]
    cli_out(capsys, "pause", "--dag", "sales", "--for", "2h")
    cli_out(capsys, "pause", "--error-type", "heap")
    out = cli_out(capsys, "paused")[1]
    assert "3 active pause(s)" in out and "storage outage" in out and "sales" in out
    assert "dag sales" in out and "until " in out and "error_type heap" in out
    assert "1 pause(s) ended" in cli_out(capsys, "resume")[1]
    assert "nothing was paused there" in cli_out(capsys, "resume")[1]
    assert "1 pause(s) ended" in cli_out(capsys, "resume", "--dag", "sales")[1]
    assert "1 pause(s) ended" in cli_out(capsys, "resume", "--all")[1]
    assert db["q"]("SELECT count(*) FROM pause WHERE resumed_at IS NULL") == [(0,)]


def test_a_pause_that_ran_out_ends_itself_and_can_be_set_again(db):
    conn = db["conn"]
    ledger.add_pause(conn, "dag", "d", "", "kim", expires_s=3600)
    ex(db, "UPDATE pause SET expires_at = clock_timestamp() - interval '1 second'")
    assert ledger.list_pauses(conn) == []
    row, made = ledger.add_pause(conn, "dag", "d", "again", "kim")
    assert made and row["expires_at"] is None
    assert db["q"]("SELECT resumed_by FROM pause ORDER BY pause_id") == [("expired",), (None,)]


def test_two_workers_pausing_at_once_make_one_pause(db):
    import concurrent.futures
    import psycopg2

    def pause(_):
        c = ledger.connect()
        try:
            return ledger.add_pause(c, "global", "", "", "w")[1]
        finally:
            c.close()
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        made = list(pool.map(pause, range(4)))
    assert made.count(True) == 1 and db["q"]("SELECT count(*) FROM pause") == [(1,)]


def test_a_pause_stops_the_next_judgment_in_a_running_system(db, capsys):
    submitted, d = db["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert len(submitted) == 2 and d is None
    cli_out(capsys, "pause", "--reason", "maintenance")
    submitted, d = db["play"]("skew_agg", "r2", {1: "skew_agg", 2: None})
    assert len(submitted) == 1 and d.action == "escalate" and "maintenance" in d.reason
    assert db["q"]("SELECT action, decided_by FROM decision ORDER BY decision_id") == [
        ("adjust", "rule"), ("escalate", "rule")]
    # the rule's answer is still on the failure row, for whoever reads it
    assert db["q"]("SELECT action, decision FROM failures ORDER BY failure_id") == [
        ("adjust", "adjust"), ("adjust", "escalate")]
    cli_out(capsys, "resume")
    submitted, d = db["play"]("skew_agg", "r3", {1: "skew_agg", 2: None})
    assert len(submitted) == 2 and d is None


def test_budget_counts_come_from_the_ledger_and_observe_is_not_counted(db, monkeypatch, evidence):
    monkeypatch.setattr(config, "BUDGET_RERUNS_PER_HOUR", 2)
    for i in (1, 2):
        submitted, d = db["play"]("skew_agg", f"r{i}", {1: "skew_agg", 2: None})
        assert d is None
    # an observed decision is not a re-run
    jt = FixtureJobType(evidence, {1: "skew_agg"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("watched", "w1", 1, scheduler="test")
    jt.submit(run, {})
    assert core.observe(run, log=db["log"].append) is None
    snap = ledger.govern_snapshot(db["conn"], "", "skew_partition", config.ENV, 300)
    assert snap["reruns"]["global_hour"] == 2 and snap["failing_jobs"] == 2
    submitted, d = db["play"]("next_job", "r3", {1: "skew_agg", 2: None})
    assert d.action == "escalate" and "limit 2" in d.reason and len(submitted) == 1
    # the budget's one message is recorded once for the window, whoever hits it next
    submitted, d = db["play"]("next_job", "r4", {1: "skew_agg", 2: None})
    rows = db["q"]("SELECT kind, channel, status FROM notification WHERE kind = 'budget' "
                   "ORDER BY notification_id")
    assert rows == [("budget", "log", "sent"), ("budget", "log", "suppressed")]


def test_the_memory_budget_adds_up_what_adjusts_raised_in_the_hour(db, monkeypatch):
    submitted, d = db["play"]("udf_pyspark_memory", "r1", {1: "udf_pyspark_memory", 2: None})
    [(path, old, new)] = db["q"]("SELECT target_path, from_value, to_value FROM candidate "
                                 "WHERE kind = 'adjust'")
    raised = governor._mem_increase_mb(path, old, new)
    assert raised > 0
    monkeypatch.setattr(config, "BUDGET_MEMORY_MB_PER_HOUR", int(raised * 1.5))
    submitted, d = db["play"]("udf_pyspark_memory", "r2", {1: "udf_pyspark_memory", 2: None})
    assert d.action == "escalate" and "memory budget used up" in d.reason


def test_many_distinct_jobs_failing_trip_one_automatic_pause_that_expires(db, monkeypatch):
    monkeypatch.setattr(config, "TRIP_JOBS", 3)
    monkeypatch.setattr(config, "TRIP_PAUSE_S", 600)
    outcomes = [db["play"](f"job{i}", "r1", {1: "skew_agg", 2: None})[1] for i in range(5)]
    assert [d is None for d in outcomes] == [True, True, False, False, False]
    assert "distinct jobs failed" in outcomes[2].reason
    [(source, who_, by_trip)] = db["q"]("SELECT source, paused_by, expires_at > now() FROM pause")
    assert (source, who_, by_trip) == ("auto", "remediator", True)
    assert db["q"]("SELECT kind, status FROM notification WHERE kind = 'trip' "
                   "ORDER BY notification_id") == [
        ("trip", "sent"), ("trip", "suppressed"), ("trip", "suppressed")]
    # a person resumes: the same storm does not trip it again within the window only
    # because the failures are older than the window
    ex(db, "UPDATE pause SET expires_at = clock_timestamp() - interval '1 second'")
    monkeypatch.setattr(config, "TRIP_WINDOW_S", 1)
    ex(db, "UPDATE failures SET collected_at = collected_at - interval '1 hour'")
    submitted, d = db["play"]("job9", "r1", {1: "skew_agg", 2: None})
    assert d is None and len(submitted) == 2


def test_resume_ends_an_automatic_pause_too(db, capsys, monkeypatch):
    monkeypatch.setattr(config, "TRIP_JOBS", 1)
    db["play"]("job0", "r1", {1: "skew_agg", 2: None})
    assert db["q"]("SELECT count(*) FROM pause WHERE resumed_at IS NULL") == [(1,)]
    assert "1 pause(s) ended" in cli_out(capsys, "resume")[1]


def test_the_migration_can_run_twice(db):
    import pathlib
    sql = (pathlib.Path(__file__).resolve().parent.parent / "infra" / "sql"
           / "21-ops-migrate-pause-budget.sql").read_text()
    for _ in range(2):
        with db["conn"].cursor() as cur:
            cur.execute(sql)
        db["conn"].commit()
