"""Late recovery (docs/late-recovery.md): a marked task with a transient failure is kept
alive past its retries until a deadline, and the downstream tasks an earlier failure left
upstream_failed are started again."""
import datetime
import json
import threading
import types

import pytest

pytest.importorskip("airflow.sdk")
from airflow.sdk import RetryDecision  # noqa: E402
from airflow.sdk.definitions.retry_policy import RetryAction  # noqa: E402

from remediator import config, recover  # noqa: E402
from remediator.adapters import airflow_policy as policy  # noqa: E402
from tests.postgres import q  # noqa: E402
from tests.small_team import samples  # noqa: E402
from tests.test_airflow_policy import RUN_ID, team_log  # noqa: E402,F401

needs_reschedule = pytest.mark.skipif(not hasattr(RetryDecision, "reschedule"),
                                      reason="Airflow 3.4 and later")


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setattr(config, "RECOVER_FOR", "1h")


def _log(*names):
    """One attempt's log after several runs of a rescheduled task: one failure each."""
    return "".join(samples.log(samples.SAMPLES[n]) for n in names)


def _fail(team_log, *names, tags=("remediator:rerun-safe",), max_tries=0, reschedules=0,
          timeout=None):
    team_log(_log(*names))
    kind, message = samples.SAMPLES[names[-1]]["exception"]
    ctx = {"run_id": RUN_ID, "task_reschedule_count": reschedules,
           "dag": types.SimpleNamespace(tags=list(tags), dagrun_timeout=timeout),
           "dag_run": types.SimpleNamespace(
               start_date=datetime.datetime.now(datetime.timezone.utc)),
           "ti": types.SimpleNamespace(try_number=1, dag_id="etl", task_id="extract",
                                       map_index=-1, task=types.SimpleNamespace(
                                           retry_delay=datetime.timedelta(seconds=10)))}
    return policy.RemediateTask("act", "etl", "extract").evaluate(
        RuntimeError(message), 1, max_tries, ctx)


def _rows(db):
    return q(db["conn"], "SELECT runs, state, reason FROM recovery")


@needs_reschedule
def test_off_by_default(db, team_log):
    assert config.RECOVER_FOR == ""
    assert _fail(team_log, "db_refused").action != RetryAction.RESCHEDULE
    assert not _rows(db)


@needs_reschedule
def test_a_transient_failure_is_rescheduled_with_growing_waits_and_uses_no_retry(
        db, team_log, on):
    waits = []
    for i in range(4):
        out = _fail(team_log, *["db_refused"] * (i + 1), reschedules=i)
        assert out.action == RetryAction.RESCHEDULE, out.reason
        assert out.max_reschedules == recover.MAX_RUNS and out.reschedule_timeout
        waits.append(out.retry_delay.total_seconds())
    assert waits == [120, 240, 480, 600]
    assert _rows(db) == [(4, "waiting", None)]


@needs_reschedule
def test_retries_the_task_still_has_are_used_first(db, team_log, on):
    assert _fail(team_log, "db_refused", max_tries=2).action == RetryAction.RETRY
    assert not _rows(db)


@needs_reschedule
def test_the_deadline_is_kept_in_the_ledger_and_ends_it(db, team_log, on):
    _fail(team_log, "db_refused")
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE recovery SET deadline = now() - interval '1 second'")
    db["conn"].commit()
    out = _fail(team_log, "db_refused", "db_refused", reschedules=1)
    assert out.action == RetryAction.FAIL and "deadline passed" in out.reason
    assert _rows(db)[0][1] == "gave_up"


@needs_reschedule
def test_the_last_wait_is_cut_to_the_deadline(db, team_log, monkeypatch):
    monkeypatch.setattr(config, "RECOVER_FOR", "90s")
    assert _fail(team_log, "db_refused").retry_delay.total_seconds() <= 90


@needs_reschedule
def test_a_late_failure_is_judged_by_its_own_error_not_the_first(db, team_log, on):
    _fail(team_log, "db_refused")
    out = _fail(team_log, "db_refused", "http_401", reschedules=1)
    assert out.action == RetryAction.FAIL and "not a transient failure" in out.reason


@needs_reschedule
@pytest.mark.parametrize("name", ["http_401", "import_missing", "check_sql"])
def test_a_failure_that_would_repeat_is_never_waited_out(db, team_log, on, name):
    assert _fail(team_log, name).action != RetryAction.RESCHEDULE
    assert not _rows(db)


@needs_reschedule
def test_only_a_task_marked_safe_is_kept_alive(db, team_log, on):
    assert _fail(team_log, "db_refused", tags=["remediator"]).action != RetryAction.RESCHEDULE
    assert not _rows(db)


@needs_reschedule
def test_a_persons_pause_stops_it(db, team_log, on):
    from remediator import ledger
    _fail(team_log, "db_refused")
    ledger.add_pause(db["conn"], "global", "", "maintenance", "me", None)
    out = _fail(team_log, "db_refused", "db_refused", reschedules=1)
    assert out.action == RetryAction.FAIL and "paused: maintenance" in out.reason


@needs_reschedule
def test_a_recovery_counts_once_toward_the_budget(db, team_log, on, monkeypatch):
    monkeypatch.setattr(config, "BUDGET_DAG_RERUNS_PER_HOUR", 1)
    for i in range(3):
        assert _fail(team_log, *["db_refused"] * (i + 1),
                     reschedules=i).action == RetryAction.RESCHEDULE
    with db["conn"].cursor() as cur:       # another task of the same DAG had one already
        cur.execute("DELETE FROM recovery")
        cur.execute("INSERT INTO recovery (job_run_id, try_number, runs, deadline) "
                    "SELECT job_run_id, 9, 1, now() FROM job_run LIMIT 1")
    db["conn"].commit()
    assert _fail(team_log, "db_refused").action != RetryAction.RESCHEDULE


@needs_reschedule
def test_it_does_not_wait_past_the_dag_runs_own_timeout(db, team_log, on):
    out = _fail(team_log, "db_refused", timeout=datetime.timedelta(seconds=30))
    assert out.action != RetryAction.RESCHEDULE


def test_without_reschedule_nothing_changes(db, team_log, on, monkeypatch):
    monkeypatch.setattr(recover, "supported", lambda: False)     # Airflow 3.3
    assert _fail(team_log, "db_refused").action != getattr(RetryAction, "RESCHEDULE", "")
    assert not _rows(db)


# ---------------------------------------------------------------- which downstream

A = "all_success"


def _restart(states, graph=None, may=lambda t: True):
    graph = graph or {"a": (set(), A), "other": (set(), A), "b": ({"a"}, A),
                      "c": ({"b"}, A), "join": ({"a", "other"}, A),
                      "report": ({"join"}, A), "cleanup": ({"a"}, "all_done")}
    return sorted(recover.to_restart("a", graph, {k: {v} for k, v in states.items()}, may))


UF = "upstream_failed"


def test_only_what_is_upstream_failed_because_of_it_is_started_again():
    states = {"a": "success", "other": "success", "b": UF, "c": UF, "join": UF, "report": UF,
              "cleanup": "success"}
    assert _restart(states) == ["b", "c", "join", "report"]


@pytest.mark.parametrize("other", ["failed", "upstream_failed", "running", "up_for_reschedule"])
def test_a_shared_downstream_waits_for_the_second_failed_upstream(other):
    states = {"a": "success", "other": other, "b": UF, "c": UF, "join": UF, "report": UF}
    assert _restart(states) == ["b", "c"]


@pytest.mark.parametrize("state", ["success", "running", "skipped", "failed", "none", "queued",
                                   "removed"])
def test_a_task_in_any_other_state_is_never_touched(state):
    states = {"a": "success", "other": "success", "b": state, "c": UF, "join": state,
              "report": UF}
    assert _restart(states) == []


def test_a_branch_skipped_upstream_blocks_all_success_and_not_none_failed():
    graph = {"a": (set(), A), "skipped": (set(), A), "both": ({"a", "skipped"}, A),
             "either": ({"a", "skipped"}, "none_failed_min_one_success")}
    states = {"a": "success", "skipped": "skipped", "both": UF, "either": UF}
    assert _restart(states, graph) == ["either"]


def test_a_task_not_marked_safe_stops_the_chain():
    states = {"a": "success", "other": "success", "b": UF, "c": UF, "join": UF, "report": UF}
    assert _restart(states, may=lambda t: t not in ("b", "join")) == []


def test_waits_grow_and_stop_at_the_cap_and_the_deadline():
    assert [recover.wait_s(120, n, 10**6) for n in range(5)] == [120, 240, 480, 600, 600]
    assert recover.wait_s(900, 3, 10**6) == 900          # the failure's own wait is longer
    assert recover.wait_s(0, 0, 10**6) == recover.MIN_WAIT_S
    assert recover.wait_s(600, 1, 45) == 45


# ---------------------------------------------------------------- after a success

@pytest.fixture
def api(monkeypatch):
    """Airflow's REST API for a run of extract >> load: what was posted."""
    from remediator.jobtypes import airflow_api
    posted, state = [], {"load": "upstream_failed", "paused": False}

    def get(path, params=None):
        if path.endswith("/taskInstances"):
            return {"total_entries": 2, "task_instances": [
                {"task_id": "extract", "state": "success"},
                {"task_id": "load", "state": state["load"]}]}
        return {"is_paused": state["paused"]}
    monkeypatch.setattr(airflow_api, "get", get)
    monkeypatch.setattr(airflow_api, "post", lambda path, body: posted.append(body) or {})
    monkeypatch.setattr(config, "AIRFLOW_API_URL", "http://airflow.test")
    return posted, state


def _succeed(tags=("remediator:rerun-safe",), try_number=2):
    def task(name, up, down):
        return types.SimpleNamespace(task_id=name, upstream_task_ids=up,
                                     downstream_task_ids=down, trigger_rule="all_success")
    extract, load = task("extract", set(), {"load"}), task("load", {"extract"}, set())
    dag = types.SimpleNamespace(tags=list(tags), tasks=[extract, load], dagrun_timeout=None)
    recover.succeeded({"dag": dag, "task": extract, "ti": types.SimpleNamespace(
        try_number=try_number, dag_id="etl", task_id="extract", run_id=RUN_ID, map_index=-1)})


def test_a_success_after_a_failure_starts_the_stopped_downstream_once(db, team_log, on, api):
    posted, _ = api
    _fail(team_log, "db_refused")
    _succeed()
    _succeed()                                     # the same success, told twice
    assert [(p["task_ids"], p["only_failed"], p["include_downstream"]) for p in posted] == [
        (["load"], True, False)]
    assert q(db["conn"], "SELECT tasks, state FROM downstream_restart") == [("load", "done")]


def test_a_recovered_try_is_recorded(db, team_log, on, api):
    if not hasattr(RetryDecision, "reschedule"):
        pytest.skip("Airflow 3.4 and later")
    _fail(team_log, "db_refused")
    recover.succeeded({"task_reschedule_count": 1, "ti": types.SimpleNamespace(
        try_number=1, dag_id="etl", task_id="extract", run_id=RUN_ID, map_index=-1)})
    assert _rows(db)[0][1] == "recovered" and not api[0]      # nothing to clear


@pytest.mark.parametrize("why", ["not marked", "paused", "dag paused", "ran already", "off"])
def test_downstream_is_left_alone(db, team_log, on, api, monkeypatch, why):
    from remediator import ledger
    posted, state = api
    _fail(team_log, "db_refused")
    if why == "paused":
        ledger.add_pause(db["conn"], "global", "", "x", "me", None)
    state["paused"] = why == "dag paused"
    if why == "ran already":
        state["load"] = "success"
    if why == "off":
        monkeypatch.setattr(config, "RECOVER_FOR", "")
    _succeed(tags=["remediator"] if why == "not marked" else ["remediator:rerun-safe"])
    assert not posted


def test_a_pause_set_while_waiting_stops_the_late_run(db, team_log, on):
    if not hasattr(RetryDecision, "reschedule"):
        pytest.skip("Airflow 3.4 and later")
    from airflow.sdk.exceptions import AirflowFailException
    from remediator import ledger
    _fail(team_log, "db_refused")
    ctx = {"task_reschedule_count": 1, "ti": types.SimpleNamespace(
        try_number=1, dag_id="etl", task_id="extract", run_id=RUN_ID, map_index=-1)}
    recover.before_run(ctx)                        # nothing is paused: it runs
    ledger.add_pause(db["conn"], "dag", "etl", "maintenance", "me", None)
    with pytest.raises(AirflowFailException, match="maintenance"):
        recover.before_run(ctx)
    assert _rows(db)[0][1] == "gave_up"


@needs_reschedule
def test_nobody_is_alerted_while_it_is_kept_alive_and_once_when_it_is_not(db, team_log, on,
                                                                          monkeypatch):
    from remediator import notify
    sent = []
    monkeypatch.setattr(notify, "notify", lambda ev, *a, **k: sent.append(ev.kind))
    assert _fail(team_log, "db_refused").action == RetryAction.RESCHEDULE
    assert not sent
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE recovery SET deadline = now() - interval '1 second'")
    db["conn"].commit()
    assert _fail(team_log, "db_refused", "db_refused", reschedules=1).action == RetryAction.FAIL
    assert sent == ["held"]


@needs_reschedule
def test_a_recovery_that_cannot_start_still_alerts(db, team_log, on, monkeypatch):
    from remediator import notify
    sent = []
    monkeypatch.setattr(notify, "notify", lambda ev, *a, **k: sent.append(ev.kind))
    out = _fail(team_log, "db_refused", timeout=datetime.timedelta(seconds=30))
    assert out.action != RetryAction.RESCHEDULE and sent == ["held"]


@needs_reschedule
def test_a_late_run_on_a_worker_with_only_its_own_log_is_still_judged(db, team_log, on):
    assert _fail(team_log, "db_refused").action == RetryAction.RESCHEDULE
    for runs in (1, 2):
        assert _fail(team_log, "db_refused", reschedules=runs).action == RetryAction.RESCHEDULE


# ---------------------------------------------------------------- what a dbt run said

BASH = ("airflow.sdk.exceptions.AirflowException",
        "Bash command failed. The command returned a non-zero exit code 1.")


def _dbt(*verdicts):
    """One log of a BashOperator running `remediator dbt`: each run fails with the same
    exception, and only what it printed differs."""
    return "".join(samples.log(dict(exception=BASH,
                                    output=[f"remediator dbt verdict: {v}"])) for v in verdicts)


@pytest.mark.parametrize("last, code", [("non_resource sql_error", "non_resource"),
                                        ("validation_failed check_failed", "validation_failed"),
                                        ("db_unavailable connection_refused", "db_unavailable")])
def test_a_late_dbt_run_is_judged_by_its_own_verdict(team_log, last, code):
    team_log(_dbt("db_unavailable connection_refused", last))
    run = types.SimpleNamespace(workflow_id="etl", task_id="extract", job="extract",
                                run_key=RUN_ID, map_index=-1, attempt=1)
    assert recover.newest_failure(run, 1, BASH[1])[1]["error_code"] == code


def test_a_late_run_waits_for_its_own_line_rather_than_read_the_one_before(team_log,
                                                                           monkeypatch):
    """Every run of a BashOperator fails with the same message."""
    monkeypatch.setattr(config, "POLICY_LOG_WAIT_S", 2)
    team_log(_dbt("db_unavailable connection_refused"))
    late = threading.Timer(0.5, team_log, [_dbt("db_unavailable connection_refused",
                                                "non_resource sql_error")])
    late.start()
    run = types.SimpleNamespace(workflow_id="etl", task_id="extract", job="extract",
                                run_key=RUN_ID, map_index=-1, attempt=1)
    try:
        assert recover.newest_failure(run, 1, BASH[1])[1]["error_code"] == "non_resource"
    finally:
        late.join()


def test_a_late_run_is_not_checked_as_a_new_retry(db, team_log, on, monkeypatch):
    """Its try's claim was checked when the try started; checked again it looks stale,
    and REMEDIATOR_STRICT=on would fail the run."""
    if not hasattr(RetryDecision, "reschedule"):
        pytest.skip("Airflow 3.4 and later")
    from remediator.adapters import airflow as adapter
    checked = []
    monkeypatch.setattr(adapter, "before_retry", lambda context, **kw: checked.append(1))
    ti = types.SimpleNamespace(try_number=1, dag_id="etl", task_id="extract",
                               run_id=RUN_ID, map_index=-1)
    policy.BeforeRetry()({"ti": ti})
    assert checked == [1]                          # an ordinary run is checked
    _fail(team_log, "db_refused")
    policy.BeforeRetry()({"ti": ti, "task_reschedule_count": 1})
    assert checked == [1]
