"""The commit-conflict reproduction job: several writers of one Iceberg table.

The fixture's log is from a real run of the job (see conftest.py); the cluster part is
not. These tests check that such a failure is classified commit_conflict, re-run by its
rule, and that the writers' failures become one incident through the write target the
shipped config/job_outputs.yaml declares.
"""
import pathlib
import sys

import pytest
import yaml

from remediator import cli, config, core
from remediator.core import RunIdentity
from remediator.jobtypes.spark import JOB_TYPE as SPARK

ROOT = pathlib.Path(__file__).resolve().parent.parent
FIXTURE = "iceberg_commit_conflict"
WRITERS = ("commit_conflict_a", "commit_conflict_b", "commit_conflict_c")


def identity(job):
    """The identity the Airflow adapter gives a writer (dags/spark_jobs.py)."""
    return {"scheduler": "airflow:local", "workflow_id": f"spark_{job}", "task_id": "run"}


@pytest.fixture
def declared(world):
    """Load the shipped declaration into the in-memory ledger, as `make outputs` would."""
    assert config.SCHEDULER == "airflow:local"
    for job in cli.load_outputs(ROOT / "config" / "job_outputs.yaml"):
        run = RunIdentity(job["job"], "any", 1, scheduler=job["scheduler"],
                          workflow_id=job["workflow_id"], task_id=job["task_id"])
        for o in job["outputs"]:
            world["ledger"].declare(run, o["identifier"], o["rerun_safe"])
    return world


def test_a_lost_commit_is_classified_commit_conflict(evidence, ruleset):
    ev = evidence(FIXTURE)
    cls = SPARK.classify(ev)
    assert (cls["error_code"], cls["failure_mode"]) == ("commit_conflict", "commit_failed")
    # The message is Iceberg's JdbcTableOperations: the metadata location was swapped.
    assert any("CommitFailedException: Cannot commit repro.orders: metadata location" in line
               for line in cls["evidence"])
    keys = [s[0] for s in SPARK.signals(ev, cls)]
    assert "exception=CommitFailedException" in keys and "driver.exit_code=1" in keys
    retryable, rows = ruleset("commit_conflict")
    sug = core.rules.choose("commit_conflict", retryable, rows, ev["config"],
                            cls["failure_mode"], SPARK.current_value)
    # Re-run, but not at once: the writer it lost to is still committing.
    assert (sug["action"], sug["delay_s"], sug["jitter_s"]) == ("retry_after", 240, 60)


def test_the_fixture_is_the_jobs_own_configuration(evidence):
    """The config part of the fixture is what faults/jobs.yaml renders for writer b."""
    sys.path.insert(0, str(ROOT / "faults"))
    import submit
    cfg = yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())
    ev = evidence(FIXTURE)
    for job in WRITERS:
        spec = submit.resolve(cfg, job, [])
        m = submit.build_manifest(cfg, job, spec, f"{job}-x", {})["spec"]
        assert m["mainApplicationFile"] == "local:///opt/jobs/iceberg_commit_conflict.py"
        env = {e["name"]: e.get("value") for e in m["driver"]["env"]}
        assert env["WRITER"] == job[-1]
        conf = m["sparkConf"]
        assert conf["spark.sql.catalog.lake"] == "org.apache.iceberg.spark.SparkCatalog"
        assert conf["spark.sql.catalog.lake.type"] == "jdbc"
        # The catalog's database credentials are not in the manifest; the job reads them
        # from the secret-backed environment.
        assert not [k for k in conf if "password" in k or k.endswith("jdbc.user")]
        assert env["PG_PASSWORD"] is None
        if job == "commit_conflict_b":
            assert ev["config"]["conf"] == conf
            assert ev["config"]["env"]["WRITER"] == "b"
    assert ev["app_name"].startswith(SPARK.unit_name(RunIdentity(
        "commit_conflict_b", "manual__2026-12-09T05:33:00+00:00", 1,
        **identity("commit_conflict_b"))))


def test_two_writers_that_lose_are_one_incident_and_one_alert(declared):
    """As it ran: writer a kept committing and completed, b and c each lost a commit."""
    play, led = declared["play"], declared["ledger"]
    _, _, a = play("commit_conflict_a", "r1", {1: None}, **identity("commit_conflict_a"))
    _, _, b = play("commit_conflict_b", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:04Z",
                   **identity("commit_conflict_b"))
    _, _, c = play("commit_conflict_c", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:05Z",
                   **identity("commit_conflict_c"))
    assert a is None                                           # the winner has no failure
    assert [(d.error_code, d.action, d.retry) for d in (b, c)] == [
        ("commit_conflict", "retry_after", True)] * 2          # each is re-run by the rule
    assert (b.incident_id, b.alert) == (None, True)            # nothing before the first one
    assert (c.incident_id, c.alert) == (1, True)               # the group's one alert
    [incident] = led.incidents
    assert (incident["members"], incident["status"], incident["confidence"]) == (
        {b.failure_id, c.failure_id}, "suspected", 0.5)
    assert sum("ALERT incident 1" in line for line in declared["log"]) == 1


def test_a_writer_that_loses_again_on_its_retry_joins_the_same_incident(declared):
    play, led = declared["play"], declared["ledger"]
    play("commit_conflict_c", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:04Z",
         **identity("commit_conflict_c"))
    _, _, b = play("commit_conflict_b", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:05Z",
                   **identity("commit_conflict_b"))
    again = core.RunIdentity("commit_conflict_b", "r1", 2, **identity("commit_conflict_b"))
    jt = core.jobtypes.get("spark")
    jt.script[2], jt.failed_at = FIXTURE, "2026-12-09T05:35:10Z"
    jt.submit(again, core.overrides_for(again, log=lambda m: None))
    core.record_attempt(again, {}, False, log=lambda m: None)
    d = core.judge(again, log=declared["log"].append, jev_client=None)
    assert (d.action, d.incident_id, d.alert) == ("retry_after", b.incident_id, False)
    assert len(led.incidents) == 1 and len(led.incidents[0]["members"]) == 3
    # The retry that failed the same way is a result for the first decision.
    assert led.outcomes[b.decision_id] == "failed_same"


def test_rerun_safety_is_declared_so_the_delay_alternative_is_eligible(declared):
    """The writers' output is declared re-run safe, so both candidates may be scored."""
    from tests.conftest import FakeJev
    fake = FakeJev()
    _, _, d = declared["play"]("commit_conflict_b", "r1", {1: FIXTURE}, jev=fake,
                               **identity("commit_conflict_b"))
    assert 240 <= d.delay_s <= 300                             # the rule's delay, jittered
    assert [(c["kind"], c["delay_s"], c["eligible"]) for c in declared["ledger"].candidates] == [
        ("retry_after", d.delay_s, True), ("retry_after", 120, True)]
    assert [s["candidate"]["action"] for s in fake.states] == [
        f"re-run with no change after waiting {d.delay_s} seconds",
        "re-run with no change after waiting 120 seconds"]


def test_an_undeclared_writer_is_not_grouped(world):
    """Without `make outputs` the same two failures stay two separate failures."""
    play = world["play"]
    play("commit_conflict_b", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:04Z",
         **identity("commit_conflict_b"))
    _, _, c = play("commit_conflict_c", "r1", {1: FIXTURE}, failed_at="2026-12-09T05:34:05Z",
                   **identity("commit_conflict_c"))
    assert c.incident_id is None and world["ledger"].incidents == []
