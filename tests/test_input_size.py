"""The input row count is found from cheap places and never trusted blindly."""
import json
import sys
import types

import pytest

from remediator import config, core, input_size, sidejudge
from tests.test_spark_submit import _as_task_log, stub  # noqa: F401 - fixture reuse

RUN = core.RunIdentity("orders", "scheduled__2026-01-01T00:00:00+00:00", 1,
                       workflow_id="daily", task_id="load")


@pytest.mark.parametrize("value, expected", [
    (0, 0), (417, 417), ("417", 417), (2**63 - 1, 2**63 - 1),
    (-1, None), (True, None), (1.0, None), ("1.5", None), ("-3", None), (" 4", None),
    ("١٢٣", None), (2**63, None), (None, None), ([5], None), ("9" * 19, None)])
def test_only_a_nonnegative_64_bit_count_is_a_count(value, expected):
    assert input_size.valid(value) == expected


def test_params_then_dag_run_conf_then_xcom():
    pulled = []
    ti = types.SimpleNamespace(task_id="load", xcom_pull=lambda **kw: pulled.append(kw) or 7)
    assert input_size.from_context({"params": {"input_rows": 5}, "ti": ti}) == 5
    conf = types.SimpleNamespace(conf={"input_rows": "6"})
    assert input_size.from_context({"params": {}, "dag_run": conf, "ti": ti}) == 6
    assert pulled == []
    assert input_size.from_context({"ti": ti}) == 7
    assert pulled == [{"task_ids": "load", "key": "input_rows"}]
    # junk or a failing store is no count, not an error
    assert input_size.from_context({"params": {"input_rows": -4}}) is None
    broken = types.SimpleNamespace(xcom_pull=lambda **kw: 1 / 0)
    assert input_size.from_context({"ti": broken}) is None
    assert input_size.from_context(None) is None
    assert input_size.from_context({"params": "text", "dag_run": object()}) is None


def test_the_last_logged_count_wins_and_lookalikes_do_not_count():
    lines = ["remediator: input_rows=10", "spark-submit orders: input_rows=12",
             "note remediator: input_rows=99", "remediator: input_rows=-5",
             "remediator: input_rows=1.5", "rows=[(1, 2)]"]
    assert input_size.from_log([{"event": x} for x in lines]) == 12
    assert input_size.from_log([{"event": "remediator: input_rows=-5"}, {}]) is None
    assert input_size.line(31) == "remediator: input_rows=31"
    with pytest.raises(ValueError):
        input_size.line(-1)


def test_a_callback_comes_first_and_a_bad_one_falls_through():
    ctx = {"params": {"input_rows": 5}}
    assert input_size.resolve(RUN, ctx, lambda run, context: 9) == 9
    assert input_size.resolve(RUN, ctx, lambda run, context: None) == 5
    assert input_size.resolve(RUN, ctx, lambda run, context: "many") == 5
    assert input_size.resolve(RUN, ctx, lambda run, context: 1 / 0) == 5
    seen = []
    input_size.resolve(RUN, ctx, lambda run, context: seen.append((run, context)))
    assert seen == [(RUN, ctx)]


def test_options_is_empty_without_a_count_so_judge_is_called_as_before(monkeypatch):
    monkeypatch.setattr(input_size, "_log_count", lambda run: None)
    assert input_size.options(RUN, {}) == {}
    assert input_size.options(RUN, {"params": {"input_rows": 3}}) == {"input_rows": 3}


def test_environment_hook(monkeypatch, tmp_path):
    (tmp_path / "rows_hook.py").write_text(
        "def count(run, context):\n    return 321 if run.job == 'orders' else None\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("REMEDIATOR_INPUT_ROWS_HOOK", "rows_hook:count")
    monkeypatch.setattr(input_size, "_log_count", lambda run: None)
    assert input_size.resolve(RUN, {}) == 321
    assert input_size.resolve(core.RunIdentity("other", "r", 1), {}) is None
    for spec in ("rows_hook:missing", "no_such_module:f", "rows_hook", ":"):
        monkeypatch.setenv("REMEDIATOR_INPUT_ROWS_HOOK", spec)
        assert input_size.hook() is None and input_size.resolve(RUN, {}) is None
    sys.modules.pop("rows_hook", None)


def test_nothing_found_is_none_even_when_everything_breaks(monkeypatch):
    monkeypatch.setattr(input_size, "from_context", lambda *a: 1 / 0)
    assert input_size.resolve(RUN, {}) is None


def test_the_spark_wrapper_logs_the_count_and_it_reads_back(stub, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.delenv("REMEDIATOR_INPUT_ROWS", raising=False)
    stub["go"](["--master", "local[2]", "job.py"], rc=1, input_rows=1234)
    assert "spark-submit orders: input_rows=1234" in stub["lines"]
    _as_task_log(stub["lines"], tmp_path)
    run = core.RunIdentity("orders", "scheduled__2026-01-01T00:00:00+00:00", 1,
                           workflow_id="daily", task_id="load", scheduler=config.SCHEDULER)
    assert input_size.resolve(run, {}) == 1234
    # from the environment, and a refused value writes nothing
    monkeypatch.setenv("REMEDIATOR_INPUT_ROWS", "55")
    stub["go"](["job.py"], rc=1)
    assert "spark-submit orders: input_rows=55" in stub["lines"]
    monkeypatch.setenv("REMEDIATOR_INPUT_ROWS", "-1")
    stub["go"](["job.py"], rc=1)
    assert not any("input_rows" in line for line in stub["lines"])


def test_a_task_that_reports_its_own_count(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    lines = []
    input_size.report(77, emit=lines.append)
    name = "dag_id=daily/run_id=scheduled__2026-01-01T00:00:00+00:00/task_id=load/attempt=1.log"
    path = tmp_path / name
    path.parent.mkdir(parents=True)
    path.write_text("\n".join(json.dumps({"event": x}) for x in lines + ["boom"]))
    assert input_size.resolve(RUN, {}) == 77


def test_the_side_judge_keeps_the_count_with_the_queued_failure(monkeypatch):
    seen = {}

    def judge(run, log=print, record_only=False, signal=None, **kw):
        seen.update(kw)
        raise RuntimeError("stop here")

    monkeypatch.setattr(core, "judge", judge)
    row = dict(job="orders", run_key="r1", try_number=1, job_type="spark", scheduler="s",
               workflow_id="daily", task_id="load", map_index=-1, generation=0,
               state=sidejudge.PENDING, lineage={"input_rows": 40}, tries=0, queue_id=1)
    sidejudge.work(row, apply=False, log=lambda m: None)
    assert seen == {"input_rows": 40}
    seen.clear()
    row["lineage"] = {"input_rows": -3}
    sidejudge.work(row, apply=False, log=lambda m: None)
    assert seen == {}
