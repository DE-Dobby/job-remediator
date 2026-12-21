"""The default: what the remediator cannot decide about is left to Airflow's own retry
settings, and only positive evidence that a re-run is risky or pointless stops the task.
REMEDIATOR_STRICT=on restores the old behaviour."""
import datetime
import types

import pytest

pytest.importorskip("airflow.sdk")
from airflow.sdk.definitions.retry_policy import RetryAction  # noqa: E402

from remediator import cli, config, core, doctor, ledger, policy_scope  # noqa: E402
from remediator.adapters import airflow_plugin  # noqa: E402
from remediator.jobtypes import airflow_api, tasklog  # noqa: E402
from tests.small_team import samples  # noqa: E402
from tests.test_airflow_policy import (RUN_ID, _evaluate_with, one_rerun_claim,  # noqa: E402,F401
                                       recorded, team_log, told)


def _judge(team_log, name, max_tries=2, mode="act"):
    team_log(samples.log(samples.SAMPLES[name]))
    return _evaluate_with(mode, max_tries=max_tries)


@pytest.fixture
def undeclared(monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")


@pytest.mark.parametrize("sample", ["db_refused", "http_503_airflow"])
def test_a_transient_failure_of_an_undeclared_task_keeps_airflows_retries(
        recorded, team_log, told, undeclared, sample):
    out = _judge(team_log, sample)
    assert (out.action, out.retry_delay) == (RetryAction.DEFAULT, None)
    assert not told["held"] and not recorded.overrides


@pytest.mark.usefixtures("strict")
def test_strict_holds_the_same_failure(recorded, team_log, told, undeclared):
    assert _judge(team_log, "db_refused").action == RetryAction.FAIL


@pytest.mark.parametrize("sample", ["http_401", "import_missing", "check_sql", "db_lost"])
def test_positive_evidence_still_stops_an_undeclared_task(recorded, team_log, told, undeclared,
                                                          sample):
    assert _judge(team_log, sample).action == RetryAction.FAIL


def test_a_ledger_that_is_down_leaves_the_task_to_airflow_and_says_how_to_fix_it(
        monkeypatch, team_log, told, undeclared, caplog):
    def down(run, **kw):
        raise RuntimeError("ledger down")
    monkeypatch.setattr(core, "judge", down)
    out = _judge(team_log, "db_refused")
    assert out.action == RetryAction.DEFAULT
    said = [r.getMessage() for r in caplog.records if "taking no action" in r.getMessage()]
    assert len(said) == 1 and "task's own retry settings apply" in said[0]


def test_a_missing_log_leaves_the_task_to_airflow(recorded, team_log, told, undeclared, caplog):
    assert _evaluate_with("act", max_tries=2).action == RetryAction.DEFAULT
    assert "nothing was judged" in caplog.text


def test_doctor_fails_on_a_log_directory_nothing_is_read_from(tmp_path, monkeypatch):
    conf = pytest.importorskip("airflow.configuration").conf
    written, empty = tmp_path / "written", tmp_path / "empty"
    (written / "dag_id=etl").mkdir(parents=True)
    empty.mkdir()
    monkeypatch.setattr(conf, "get", lambda section, key, **kw: str(written))
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    for directory, level in ((tmp_path / "gone", "FAIL"), (empty, "FAIL"), (written, "ok"),
                             ("", "ok")):
        monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(directory))
        assert [c.level for c in doctor.log_checks()] == [level]


def test_a_manual_pause_still_stops_an_undeclared_task(recorded, team_log, told, undeclared,
                                                       monkeypatch):
    monkeypatch.setattr(recorded, "govern_snapshot", lambda *a: {
        "pauses": [{"source": "manual", "scope": "global"}]}, raising=False)
    out = _judge(team_log, "db_refused")
    assert out.action == RetryAction.FAIL and "paused" in out.reason


def test_the_tasks_own_retry_delay_is_not_shortened():
    d = core.Decision(True, "as-is", action="retry_after", delay_s=120, error_code="x")
    from remediator.adapters import airflow as adapter
    ctx = {"ti": types.SimpleNamespace(task=types.SimpleNamespace(
        retry_delay=datetime.timedelta(hours=1)))}
    assert adapter.retry_delay(d, ctx) is None            # Airflow applies the task's own


@pytest.mark.parametrize("tags, safe", [
    ([], False),
    (["remediator:rerun-safe"], True),
    (["remediator:rerun-safe:extract"], True),
    (["remediator:rerun-safe:load"], False)])
def test_the_dag_tag_marks_a_task_safe(tags, safe, monkeypatch):
    monkeypatch.setattr(config, "POLICY", "observe")
    assert policy_scope.marked_safe("extract", tags) is safe
    assert policy_scope.covers("etl", "extract", tags + ["remediator"])


def test_the_tag_counts_only_where_the_file_declares_nothing(db):
    conn = db["conn"]
    run = core.RunIdentity("j", RUN_ID, 1, scheduler="s", workflow_id="etl", task_id="extract")
    job = ledger.ensure_run(conn, run).job_id
    now = datetime.datetime.now(datetime.timezone.utc)
    assert ledger.rerun_safety(conn, job, now)["rerun_safe"] == "unknown"
    ledger.set_tagged_safe(conn, job, True)
    assert ledger.rerun_safety(conn, job, now)["rerun_safe"] == "yes"
    assert [o["revision"] for o in ledger.job_outputs(conn, job, now)] == ["dag-tag"]
    with conn.cursor() as cur:
        cur.execute("INSERT INTO dataset (kind, identifier) VALUES ('iceberg_table', 'a.b') "
                    "RETURNING dataset_id")
        cur.execute("INSERT INTO job_output (job_id, dataset_id, source, rerun_safe, valid_from) "
                    "VALUES (%s, %s, 'declared', 'no', now())", (job, cur.fetchone()[0]))
    conn.commit()
    later = datetime.datetime.now(datetime.timezone.utc)
    assert ledger.rerun_safety(conn, job, later)["rerun_safe"] == "no"      # the more careful one
    ledger.set_tagged_safe(conn, job, False)
    assert ledger.rerun_safety(conn, job, later)["rerun_safe"] == "no"


@pytest.mark.parametrize("logger", ["airflow.dag_processing.bundles", "airflow.sdk.definitions",
                                    "remediator.adapters.airflow"])
def test_airflows_and_the_remediators_own_lines_are_not_task_output(logger):
    assert not tasklog.is_output({"logger": logger, "event": "loaded", "level": "info"})


@pytest.mark.parametrize("logger", ["task.stdout",
                                    "airflow.task.hooks.standard.subprocess.SubprocessHook"])
def test_what_a_task_prints_is_still_output(logger):
    assert tasklog.is_output({"logger": logger, "event": "rows 1", "level": "info"})


@pytest.mark.parametrize("argv, scheduler", [
    ([], "manual"), (["--workflow", "etl"], "sched"), (["--scheduler", "x"], "x")])
def test_judge_takes_the_deployments_scheduler_when_a_dag_is_named(monkeypatch, argv, scheduler):
    seen = []
    monkeypatch.setattr(config, "SCHEDULER", "sched")
    monkeypatch.setattr(core, "judge", lambda run, **kw: seen.append(run.scheduler)
                        or core.Decision(False, "x"))
    cli.main(["judge", "job", "r1", "1"] + argv)
    assert seen == [scheduler]


def test_judge_of_an_attempt_recorded_under_another_name_says_so(monkeypatch):
    import psycopg2.errors

    def twice(run, **kw):
        raise psycopg2.errors.UniqueViolation("duplicate key")
    monkeypatch.setattr(core, "judge", twice)
    with pytest.raises(SystemExit) as e:
        cli.main(["judge", "job", "r1", "1"])
    assert "--scheduler" in str(e.value) and "--workflow" in str(e.value)


def test_the_airflow_plugin_hands_tasks_to_the_policy(monkeypatch):
    seen = []
    from remediator.adapters import airflow_policy
    monkeypatch.setattr(airflow_policy, "task_policy", seen.append)
    airflow_plugin.task_policy("a task")
    assert seen == ["a task"]


def test_doctor_fails_on_states_in_which_nothing_would_be_done(db, monkeypatch):
    monkeypatch.setattr(config, "get", lambda name, default=None: default)
    monkeypatch.setattr(config, "POLICY", "off")
    [c] = doctor.policy_checks([])
    assert c.level == "FAIL"
    with db["conn"].cursor() as cur:
        cur.execute("INSERT INTO judge_queue (scheduler, workflow_id, task_id, job, job_type, "
                    "run_key, try_number, queued_at) VALUES ('s','d','t','t','airflow_task','r',1,"
                    " now() - interval '1 hour')")
    db["conn"].commit()
    got = {c.name: c for c in doctor.safety_checks(db["conn"])}
    assert got["side judge"].level == "FAIL"


def test_doctor_without_an_api_url_fails_only_where_it_is_needed(monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "")
    monkeypatch.setattr(config, "JUDGE_MODE", "sync")
    monkeypatch.setattr(config, "MANAGED_RETRY", ("etl.load",))
    [c], _ = doctor.airflow_checks()
    assert c.level == "FAIL" and "REMEDIATOR_MANAGED_RETRY" in c.detail
