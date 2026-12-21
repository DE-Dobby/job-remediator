"""The Airflow cluster policy: which tasks it covers, what it attaches, and that a task
it cannot judge keeps Airflow's own retry behaviour.

Skipped when Airflow is not installed. The task logs are the hand-written fixtures of
tests/fixtures/task_logs/plain/.
"""
import datetime
import importlib.util
import pathlib
import sys
import types

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk import DAG, BaseOperator, RetryAction  # noqa: E402
from airflow.sdk.exceptions import AirflowTaskTimeout  # noqa: E402

from remediator import config, core, jobtypes  # noqa: E402
from remediator.adapters import airflow as adapter  # noqa: E402
from remediator.adapters import airflow_policy as policy  # noqa: E402
from remediator.jobtypes import airflow_task  # noqa: E402


@pytest.fixture(autouse=True)
def one_rerun_claim(monkeypatch):
    """The decisions here are not stored in a ledger: the claim (rerun_guard.py, tested in
    test_rerun_guard.py) always succeeds, and the calls are kept in `claims`."""
    claims = []
    def claim(run, d, context=None):
        claims.append((run.attempt, d.action))
        return None
    monkeypatch.setattr(adapter, "claim_retry", claim)
    monkeypatch.setattr(policy, "claim_retry", claim, raising=False)
    return claims

ROOT = pathlib.Path(__file__).resolve().parent.parent
LOGS = ROOT / "tests" / "fixtures" / "task_logs" / "plain"
RUN_ID = "scheduled__2026-01-01T00:00:00+00:00"


# ---------------------------------------------------------------- which tasks

@pytest.mark.parametrize("mode,tags,include,exclude,expected", [
    # off, the default, and anything that is not a mode: nothing, whatever else says
    ("off", ["remediator"], ("*",), (), None),
    ("", ["remediator"], ("*",), (), None),
    ("acting", ["remediator"], ("*",), (), None),
    # on, and nothing names the task: left alone
    ("act", [], (), (), None),
    ("observe", ["etl", "nightly"], ("other_dag", "etl.load"), (), None),
    # a tag opts the DAG in, at the deployment's mode
    ("observe", ["remediator"], (), (), "observe"),
    ("act", ["etl", "Remediator"], (), (), "act"),
    # a pattern opts in without a tag: a dag_id, a dag_id.task_id, or everything
    ("act", [], ("etl",), (), "act"),
    ("act", [], ("etl_*", "x"), (), None),
    ("act", [], ("et*",), (), "act"),
    ("act", [], ("etl.extract",), (), "act"),
    ("act", [], ("*.extract",), (), "act"),
    ("act", [], ("etl.load",), (), None),
    ("observe", [], ("*",), (), "observe"),
    # opting out wins over a tag and over an inclusion
    ("act", ["remediator", "remediator:off"], ("*",), (), None),
    ("act", ["remediator"], ("*",), ("etl",), None),
    ("act", ["remediator"], (), ("etl.extract",), None),
    ("act", ["remediator"], (), ("etl.load",), "act"),
    # a tag can hold a DAG at observe, and cannot make it act
    ("act", ["remediator:observe"], (), (), "observe"),
    ("act", ["remediator", "remediator:observe"], ("*",), (), "observe"),
    ("observe", ["remediator:act"], (), (), None),
])
def test_which_tasks_are_covered(mode, tags, include, exclude, expected):
    assert policy.covers("etl", "extract", tags, mode=mode, include=include,
                         exclude=exclude) == expected


def test_the_policy_is_off_unless_it_is_turned_on(monkeypatch):
    """The shipped defaults: no mode, no pattern. Read from a clean environment."""
    for name in ("REMEDIATOR_POLICY", "REMEDIATOR_POLICY_INCLUDE", "REMEDIATOR_POLICY_EXCLUDE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", "/nonexistent/.env")
    spec = importlib.util.spec_from_file_location("clean_config", config.__file__)
    clean = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(clean)
    assert (clean.POLICY, clean.POLICY_INCLUDE, clean.POLICY_EXCLUDE) == ("off", (), ())
    assert policy.covers("etl", "extract", ["remediator"], mode=clean.POLICY,
                         include=clean.POLICY_INCLUDE, exclude=clean.POLICY_EXCLUDE) is None


# ---------------------------------------------------------------- what is attached

class Op(BaseOperator):
    def execute(self, context):
        pass


def _dag(dag_id="etl", tags=(), **task_args):
    with DAG(dag_id=dag_id, schedule=None, tags=list(tags)) as dag:
        Op(task_id="extract", **task_args)
        Op(task_id="load", **task_args)
    return dag


@pytest.fixture
def settings(monkeypatch):
    def use(mode, include=(), exclude=()):
        monkeypatch.setattr(config, "POLICY", mode)
        monkeypatch.setattr(config, "POLICY_INCLUDE", tuple(include))
        monkeypatch.setattr(config, "POLICY_EXCLUDE", tuple(exclude))
    return use


def _apply(dag):
    for t in dag.tasks:
        policy.task_policy(t)
    return {t.task_id: t.retry_policy for t in dag.tasks}


def test_off_attaches_nothing(settings):
    settings("off", include=["*"])
    assert _apply(_dag(tags=["remediator"])) == {"extract": None, "load": None}


def test_a_tagged_dag_gets_the_policy_on_every_task(settings):
    settings("observe")
    got = _apply(_dag(tags=["remediator"]))
    assert all(isinstance(p, policy.RemediateTask) for p in got.values())
    assert [(p.mode, p.workflow_id, p.task_id) for p in got.values()] == [
        ("observe", "etl", "extract"), ("observe", "etl", "load")]
    assert _apply(_dag("other")) == {"extract": None, "load": None}


def test_patterns_cover_tasks_of_untagged_dags(settings):
    settings("act", include=["etl.load", "report_*"], exclude=["report_weekly"])
    got = _apply(_dag())
    assert got["extract"] is None and got["load"].mode == "act"
    assert all(_apply(_dag("report_daily")).values())
    assert not any(_apply(_dag("report_weekly")).values())
    assert not any(_apply(_dag(tags=["remediator:off"])).values())


def test_a_task_that_has_a_retry_policy_keeps_it(settings):
    """The DAGs that attach the remediator themselves, or any other policy."""
    settings("act", include=["*"])
    own = adapter.Remediate("orders", workflow_id="etl", task_id="extract")
    with DAG(dag_id="etl", schedule=None, tags=["remediator"]) as dag:
        Op(task_id="extract", retry_policy=own)
    assert _apply(dag) == {"extract": own}


def test_nothing_else_about_the_task_changes(settings):
    settings("act")
    dag = _dag(tags=["remediator"], retries=4, retry_delay=datetime.timedelta(seconds=90),
               execution_timeout=datetime.timedelta(minutes=5), retry_exponential_backoff=2.0)
    before = [dict(vars(t)) for t in dag.tasks]
    _apply(dag)
    for task, was in zip(dag.tasks, before):
        now = dict(vars(task))
        assert was.pop("retry_policy") is None and now.pop("retry_policy") is not None
        assert was.pop("_pre_execute_hook") is None and callable(now.pop("_pre_execute_hook"))
        assert now == was
        assert (task.retries, task.retry_delay) == (4, datetime.timedelta(seconds=90))


def test_applied_twice_it_attaches_once(settings):
    settings("observe")
    dag = _dag(tags=["remediator"])
    first = _apply(dag)
    assert _apply(dag) == first


def test_a_mapped_task_is_covered(settings):
    settings("observe")
    with DAG(dag_id="etl", schedule=None, tags=["remediator"]) as dag:
        Op.partial(task_id="extract").expand(doc_md=["a", "b"])
    got = _apply(dag)
    assert got["extract"].mode == "observe"


def test_the_policy_never_raises(settings):
    """An exception in a cluster policy stops Airflow from loading the DAG."""
    settings("act", include=["*"])

    class Broken:
        task_id = "extract"
        retry_policy = None

        @property
        def dag_id(self):
            raise RuntimeError("no dag")
    policy.task_policy(Broken())
    policy.task_policy(object())


# ---------------------------------------------------------------- the settings file

def _local_settings():
    path = ROOT / "infra" / "airflow" / "config" / "airflow_local_settings.py"
    spec = importlib.util.spec_from_file_location("shipped_local_settings", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_settings_file_hands_tasks_to_the_policy(settings):
    module = _local_settings()
    assert module.__all__ == ["task_policy"] and module.ROOT == ROOT
    settings("observe")
    dag = _dag(tags=["remediator"])
    for t in dag.tasks:
        module.task_policy(t)
    assert all(isinstance(t.retry_policy, policy.RemediateTask) for t in dag.tasks)


def test_the_settings_file_leaves_tasks_alone_when_the_remediator_cannot_be_imported(
        settings, monkeypatch):
    module = _local_settings()
    settings("act", include=["*"])
    monkeypatch.setitem(sys.modules, "remediator.adapters.airflow_policy", None)
    monkeypatch.delattr(sys.modules["remediator.adapters"], "airflow_policy")
    dag = _dag(tags=["remediator"])
    for t in dag.tasks:
        module.task_policy(t)
    assert [t.retry_policy for t in dag.tasks] == [None, None]


# ---------------------------------------------------------------- judging a failure

@pytest.fixture
def logdir(tmp_path, monkeypatch):
    """An Airflow log directory, and a function that puts a fixture in it as an attempt."""
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    monkeypatch.setattr(config, "POLICY_LOG_WAIT_S", 0)

    def put(fixture, attempt=1):
        path = tmp_path / f"dag_id=etl/run_id={RUN_ID}/task_id=extract/attempt={attempt}.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text((LOGS / f"{fixture}.log").read_text())
        return path
    return put


@pytest.fixture
def recorded(world, monkeypatch):
    """core on the in-memory ledger with the real airflow_task job type."""
    monkeypatch.setattr(jobtypes, "get", lambda name: airflow_task.JOB_TYPE)
    return world["ledger"]


def _evaluate(mode, attempt=1, exception=None, context="ti"):
    if context == "ti":
        context = {"run_id": RUN_ID, "ti": types.SimpleNamespace(
            try_number=attempt, dag_id="etl", task_id="extract", map_index=-1)}
    return policy.RemediateTask(mode, "etl", "extract").evaluate(
        exception or RuntimeError("x"), attempt, 2, context)


@pytest.mark.parametrize("fixture,would", [
    ("permission_denied", "escalate"), ("connection_refused", "retry_after"),
    ("unknown_health", "escalate")])
def test_observe_records_the_decision_and_leaves_the_retry_to_airflow(recorded, logdir,
                                                                      fixture, would):
    logdir(fixture)
    out = _evaluate("observe")
    assert (out.action, out.retry_delay, out.reason) == (RetryAction.DEFAULT, None, None)
    [d] = recorded.decisions
    assert (d["action"], d["mode"]) == (would, "observe")
    assert not recorded.overrides


@pytest.mark.parametrize("mode", ["observe", "act"])
def test_the_count_in_the_task_metadata_reaches_the_judgment_without_a_dag_change(
        recorded, logdir, monkeypatch, mode):
    logdir("connection_refused")
    seen = []
    real = core.judge
    monkeypatch.setattr(core, "judge", lambda run, **kw: seen.append(kw.get("input_rows", "-"))
                        or real(run, **kw))
    ti = types.SimpleNamespace(try_number=1, dag_id="etl", task_id="extract", map_index=-1)
    for params in ({"input_rows": 812}, {"input_rows": -5}, {}):
        recorded.decisions.clear()
        policy.RemediateTask(mode, "etl", "extract").evaluate(
            RuntimeError("x"), 1, 2, {"run_id": RUN_ID, "params": params, "ti": ti})
    assert seen == [812, "-", "-"]          # a bad or missing count is no count at all


def test_act_follows_an_escalation(recorded, logdir):
    logdir("permission_denied")
    out = _evaluate("act")
    [d] = recorded.decisions
    assert (out.action, out.reason) == (RetryAction.FAIL, d["reason"])
    assert d["mode"] != "observe"


@pytest.mark.usefixtures("strict")
def test_act_waits_as_the_rule_says_then_stops(recorded, logdir):
    """service_unreachable: re-run after 300s, twice, then left for a human."""
    outs = []
    for attempt in (1, 2, 3):
        logdir("connection_refused", attempt)
        outs.append(_evaluate("act", attempt))
    assert [(o.action, o.retry_delay) for o in outs] == [
        (RetryAction.RETRY, datetime.timedelta(seconds=300)),
        (RetryAction.RETRY, datetime.timedelta(seconds=300)),
        (RetryAction.FAIL, None)]


def test_act_leaves_a_failure_no_rule_knows_to_airflow(recorded, logdir):
    """`unknown` is escalated in the ledger, but the task keeps its own retries."""
    logdir("unknown_health")
    out = _evaluate("act")
    assert out.action == RetryAction.DEFAULT
    assert [d["action"] for d in recorded.decisions] == ["escalate"]


@pytest.mark.parametrize("reason", [
    "output verification held: output multiset mismatch",
    "output unverified: check request fence or complete pre-write history",
    "atomic batch unavailable, committed or conflicting",
    "the run already had its one memory retry (executor.memory=1g) and it did not finish "
    "verified: a person takes it",
])
def test_act_fails_an_unknown_failure_that_a_safety_check_holds(recorded, logdir, monkeypatch,
                                                                reason):
    logdir("unknown_health")
    monkeypatch.setattr(core, "judge",
                        lambda run, **kw: core.Decision(False, reason, "unknown"))
    out = _evaluate("act")
    assert (out.action, out.reason) == (RetryAction.FAIL, reason)


def test_the_identity_is_the_airflow_task_of_this_deployment(recorded, logdir, monkeypatch):
    seen = []
    judge = core.judge
    monkeypatch.setattr(core, "judge", lambda run, **kw: seen.append((run, kw)) or judge(run, **kw))
    logdir("permission_denied")
    _evaluate("act", exception=AirflowTaskTimeout())
    [(run, kw)] = seen
    assert run == core.RunIdentity("extract", RUN_ID, 1, "airflow_task",
                                   scheduler=config.SCHEDULER, workflow_id="etl",
                                   task_id="extract")
    assert kw["signal"] == "timeout"


@pytest.mark.parametrize("mode", ["observe", "act"])
def test_without_a_failure_in_the_log_nothing_is_judged(recorded, logdir, mode):
    out = _evaluate(mode)                       # no log at all
    assert out.action == RetryAction.DEFAULT
    logdir("not_failed")                        # a log that shows no failure
    assert _evaluate(mode).action == RetryAction.DEFAULT
    assert not recorded.decisions and not recorded.failures


def test_a_failure_that_reaches_the_log_a_moment_later_is_waited_for(recorded, logdir,
                                                                     monkeypatch):
    """The supervisor writes the log file; the line can be behind the policy."""
    monkeypatch.setattr(config, "POLICY_LOG_WAIT_S", 30)
    naps = []

    def nap(seconds):
        naps.append(seconds)
        if len(naps) == 1:
            logdir("not_failed")                # the file exists, the failure is not in it
        if len(naps) == 3:
            logdir("permission_denied")
    monkeypatch.setattr(adapter.time, "sleep", nap)
    assert _evaluate("act").action == RetryAction.FAIL
    assert len(naps) == 3


@pytest.mark.parametrize("mode", ["observe", "act"])
def test_a_judgment_that_fails_leaves_the_task_to_airflow_when_re_runs_are_allowed(
        recorded, logdir, monkeypatch, mode):
    logdir("permission_denied")
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")

    def down(run, **kw):
        raise ConnectionError("ledger down")
    monkeypatch.setattr(core, "judge", down)
    assert _evaluate(mode).action == RetryAction.DEFAULT


@pytest.mark.usefixtures("strict")
def test_a_judgment_that_fails_holds_an_acting_task_and_leaves_an_observed_one(
        recorded, logdir, monkeypatch):
    """By default no re-run is made for a failure nobody judged; observing changes nothing."""
    logdir("permission_denied")
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")

    def down(run, **kw):
        raise ConnectionError("ledger down")
    monkeypatch.setattr(core, "judge", down)
    out = _evaluate("act")
    assert out.action == RetryAction.FAIL and "ledger down" in out.reason
    assert _evaluate("observe").action == RetryAction.DEFAULT


@pytest.mark.parametrize("mode", ["observe", "act"])
def test_without_a_run_id_nothing_is_judged(recorded, logdir, mode):
    logdir("permission_denied")
    assert _evaluate(mode, context=None).action == RetryAction.DEFAULT
    assert _evaluate(mode, context={"run_id": None}).action == RetryAction.DEFAULT
    assert not recorded.decisions


def test_the_log_is_read_where_airflow_writes_it_unless_a_directory_is_set(
        recorded, logdir, tmp_path, monkeypatch):
    from airflow.configuration import conf
    logdir("permission_denied")
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", "")
    monkeypatch.setattr(conf, "get", lambda section, key, **kw: str(tmp_path)
                        if (section, key) == ("logging", "base_log_folder") else None)
    assert _evaluate("act").action == RetryAction.FAIL
    assert config.AIRFLOW_LOG_DIR == str(tmp_path)
    # A directory that was set is kept, and so is the REST API as the source.
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", "/somewhere/else")
    policy._use_airflow_log_dir()
    assert config.AIRFLOW_LOG_DIR == "/somewhere/else"
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", "")
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "api")
    policy._use_airflow_log_dir()
    assert config.AIRFLOW_LOG_DIR == ""


def test_a_task_that_ran_spark_submit_through_the_wrapper_is_judged_as_a_spark_job(
        world, logdir, monkeypatch):
    """The log has the wrapper's lines: the settings it ran with, the driver output and
    the exit code. The policy reads them as the Spark job type does, so an `adjust`
    has a value to step from; the job is the wrapper's name for it."""
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    seen = []
    judge = core.judge
    monkeypatch.setattr(core, "judge", lambda run, **kw: seen.append(run) or judge(run, **kw))
    logdir("wrapper_broadcast")
    out = _evaluate("act")
    [run] = seen
    assert (run.job_type, run.job, run.task_id) == ("spark", "orders", "extract")
    [d] = world["ledger"].decisions
    assert (d["action"], out.action) == ("adjust", RetryAction.RETRY)
    assert [(o["target_path"], o["value"]) for o in world["ledger"].overrides] == [
        ("driver.memory", "2g")]


# ---------------------------------------------------------------- a small team's tasks

from tests.small_team import samples as team_samples  # noqa: E402
from tests.small_team import spark_logs as team_spark  # noqa: E402


def _evaluate_with(mode, *, max_tries, attempt=1, exception=None, managed=False):
    ctx = {"run_id": RUN_ID, "ti": types.SimpleNamespace(
        try_number=attempt, dag_id="etl", task_id="extract", map_index=-1)}
    return policy.RemediateTask(mode, "etl", "extract", managed).evaluate(
        exception or RuntimeError("x"), attempt, max_tries, ctx)


@pytest.fixture
def told(monkeypatch):
    """What `tell_held` was asked to tell, and what the side judge was asked to queue."""
    said = {"held": [], "queued": []}
    monkeypatch.setattr(policy, "tell_held", lambda run, d, why: said["held"].append((d.action, why)))
    monkeypatch.setattr(policy.sidejudge, "enqueue_decided",
                        lambda run, d, signal=None: said["queued"].append((run.attempt, d.action,
                                                                           d.delay_s)) or 7)
    return said


@pytest.fixture
def team_log(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "AIRFLOW_LOG_SOURCE", "dir")
    monkeypatch.setattr(config, "POLICY_LOG_WAIT_S", 0)

    def put(text, attempt=1):
        path = tmp_path / f"dag_id=etl/run_id={RUN_ID}/task_id=extract/attempt={attempt}.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return put


def test_managed_retry_is_off_unless_the_dag_or_a_pattern_says_so(settings, monkeypatch):
    settings("act")
    assert [p.managed for p in _apply(_dag(tags=["remediator"])).values()] == [False, False]
    assert all(p.managed for p in _apply(_dag(tags=["remediator", "remediator:retry"])).values())
    monkeypatch.setattr(config, "MANAGED_RETRY", ("etl.load",))
    got = _apply(_dag(tags=["remediator"]))
    assert (got["extract"].managed, got["load"].managed) == (False, True)


def test_a_task_with_no_retries_is_held_and_a_person_is_told(recorded, team_log, told):
    """retries=0: the rules say wait and run again, but Airflow has no attempt to give."""
    team_log(team_samples.log(team_samples.SAMPLES["http_503_airflow"]))
    out = _evaluate_with("act", max_tries=0)
    assert out.action == RetryAction.FAIL and "retries=0" in out.reason
    assert told["held"] == [("retry_after", told["held"][0][1])] and not told["queued"]
    assert "REMEDIATOR_MANAGED_RETRY" in told["held"][0][1]


def test_a_managed_task_with_no_retries_is_cleared_by_the_side_judge(recorded, team_log, told):
    team_log(team_samples.log(team_samples.SAMPLES["http_503_airflow"]))
    out = _evaluate_with("act", max_tries=0, managed=True)
    assert out.action == RetryAction.FAIL and "side judge clears it (queue_id=7" in out.reason
    assert told["queued"] == [(1, "retry_after", 120)] and not told["held"]


@pytest.mark.usefixtures("strict")
def test_a_task_with_retries_left_keeps_airflows_own_retry(recorded, team_log, told):
    team_log(team_samples.log(team_samples.SAMPLES["http_503_airflow"]))
    out = _evaluate_with("act", max_tries=2, managed=True)
    assert (out.action, out.retry_delay) == (RetryAction.RETRY, datetime.timedelta(seconds=120))
    assert not told["held"] and not told["queued"]


def test_managed_retry_never_re_runs_what_the_rules_escalate(recorded, team_log, told):
    """A failed data check stays with a person, managed or not."""
    team_log(team_samples.log(team_samples.SAMPLES["check_sql"]))
    out = _evaluate_with("act", max_tries=0, managed=True)
    assert out.action == RetryAction.FAIL and not told["queued"]


@pytest.mark.usefixtures("strict")
def test_managed_retry_keeps_the_hold_on_a_job_nobody_declared_safe(recorded, team_log, told,
                                                                   monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    team_log(team_samples.log(team_samples.SAMPLES["http_503_airflow"]))
    out = _evaluate_with("act", max_tries=0, managed=True)
    assert out.action == RetryAction.FAIL and not told["queued"]
    assert "not declared re-run safe" in out.reason


@pytest.mark.usefixtures("strict")
@pytest.mark.parametrize("name, action", [("timeout_silent", RetryAction.RETRY),
                                          ("timeout_progressing", RetryAction.FAIL)])
def test_an_execution_timeout_is_told_hung_from_slow(recorded, team_log, told, name, action):
    team_log(team_samples.log(team_samples.SAMPLES[name]))
    out = _evaluate_with("act", max_tries=2, exception=AirflowTaskTimeout())
    assert out.action == action
    [d] = recorded.decisions
    assert d["action"] == ("retry_after" if action == RetryAction.RETRY else "escalate")


@pytest.mark.usefixtures("strict")
def test_an_execution_timeout_is_not_re_run_when_nobody_declared_the_task_safe(
        recorded, team_log, told, monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    team_log(team_samples.log(team_samples.SAMPLES["timeout_silent"]))
    out = _evaluate_with("act", max_tries=2, exception=AirflowTaskTimeout())
    assert out.action == RetryAction.FAIL and "not declared re-run safe" in out.reason


@pytest.fixture
def spark_task(world, team_log, monkeypatch):
    """The real Spark job type on the in-memory ledger, for a task that ran spark-submit."""
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "NO_WRITE_ERRORS", ("heap",))
    monkeypatch.setenv("REMEDIATOR_SPARK_MASTER_UI", "off")
    monkeypatch.delenv("SPARK_CONF_DIR", raising=False)
    monkeypatch.delenv("SPARK_HOME", raising=False)
    return team_log


@pytest.mark.usefixtures("strict")
def test_a_plain_spark_submit_is_judged_as_spark_but_takes_no_setting(spark_task, told):
    spark_task(team_spark.log(team_spark.OOM_EXECUTOR))
    out = _evaluate_with("act", max_tries=2)
    assert out.action == RetryAction.FAIL and "remediator spark-args" in out.reason
    assert told["held"] and told["held"][0][0] == "adjust"


def test_with_spark_args_the_adjustment_is_re_run(spark_task, told):
    log = team_spark.log(team_spark.OOM_EXECUTOR + ["remediator spark-args etl: no override"])
    spark_task(log)
    out = _evaluate_with("act", max_tries=2)
    assert out.action == RetryAction.RETRY and not told["held"]


def test_spark_job_detection(spark_task, monkeypatch):
    run = core.RunIdentity("extract", RUN_ID, 1, scheduler=config.SCHEDULER, workflow_id="etl",
                           task_id="extract")
    spark_task(team_spark.log(team_spark.OOM_EXECUTOR))
    assert policy._spark_job(run) == ("extract", False)
    spark_task(team_spark.log(team_spark.OOM_EXECUTOR + ["spark-submit orders: rc=1 12s"]))
    assert policy._spark_job(run) == ("orders", True)
    spark_task(team_samples.log(team_samples.SAMPLES["http_503_airflow"]))
    assert policy._spark_job(run) == (None, False)
    spark_task(team_samples.log({"exception": ("airflow.sdk.exceptions.AirflowException", "SSH operator error: exit status = 1"),
                                 "output": ["Running command: spark-submit --master yarn job.py"]}))
    assert policy._spark_job(run) == (None, False)           # an SSH operator's command runs elsewhere
    spark_task(team_samples.log({"exception": ("RuntimeError", "spark-submit exited with 1"),
                                 "output": ["spark-submit --master local[2] job.py"]}))
    assert policy._spark_job(run) == ("extract", False)      # a Python task printed its command
