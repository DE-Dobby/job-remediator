"""The small classifier (remediator/model.py): features, the baseline, the logistic model,
the model file, the split and the metrics, on synthetic ledger rows, and that in the
judgment it only stores and decides nothing. No real data and no database.

The rows are made up: made-up outcomes of made-up jobs. Training the logistic model
needs scikit-learn and its tests are skipped without it.
"""
import datetime
import json
import random

import pytest

from remediator import cli, config, ledger, model
from remediator.core import RunIdentity

T0 = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)


def feat(code="commit_conflict", mode="commit_failed", kind="retry_after", delay=240,
         attempt=1, signals=("task.exit_code=1",), rate=0.5, env="production", **cat):
    num = {n: 0 for n in model.NUMBERS}
    num.update(attempt=attempt, attempts_left=3 - attempt, delay_s=delay)
    for s in model.SCOPES:
        num[f"{s}.rate"] = rate
    return {"version": model.FEATURE_VERSION,
            "cat": {"error_code": code, "failure_mode": mode, "provenance": "by_name",
                    "job_type": "spark", "job_kind": "batch", "kind": kind,
                    "target_path": "none", "rerun_safe": "yes", "env": env,
                    "in_incident": "no", "rule_answer": "yes", **cat},
            "num": num, "signals": list(signals)}


def make_rows(n_jobs=4, runs=14, seed=1, success=lambda code, i: i % 4 != 0,
              codes=("commit_conflict", "s3_slowdown"), env="production"):
    """Synthetic outcomes: each job has `runs` runs per error type, a run per hour."""
    rnd = random.Random(seed)
    rows, k = [], 0
    for j in range(1, n_jobs + 1):
        for i in range(runs):
            for code in codes:
                k += 1
                ok = success(code, i) if code == codes[0] else rnd.random() < 0.8
                rows.append({
                    "decision_id": k, "failure_id": k, "job_id": j, "job_run_id": k,
                    "incident_id": None, "decided_at": T0 + datetime.timedelta(hours=i, minutes=j),
                    "observed_at": T0 + datetime.timedelta(hours=i + 6), "error_code": code,
                    "status": "succeeded" if ok else "failed_same", "env": env,
                    "output_check": "passed",
                    "features": feat(code=code, attempt=1 + (i % 2), delay=240 + 60 * (i % 2)),
                    "jev_score": None})
    return rows


# ---------------------------------------------------------------- features

def test_features_hold_categories_counts_and_signal_keys_only():
    run = RunIdentity("orders_daily", "r1", 2, scheduler="airflow:prod", workflow_id="dag_x",
                      task_id="load_orders")
    cls = {"error_code": "heap", "failure_mode": "executor_oom"}
    cand = {"kind": "adjust", "target_path": "executor.memory", "from_value": "1g",
            "to_value": "1536m", "delay_s": None, "position": 1}
    prec = {"job_error_action": {"succeeded": 3, "failed_same": 1},
            "others_error_action": {"succeeded": 9}}
    f = model.features(run=run, cls=cls, signal_keys=["b", "a", "a"], candidate=cand,
                       precedent=prec, group={"members": 3, "incident_id": 5},
                       provenance="reproduced", rerun_safe="yes", max_tries=3, asis_retries=1,
                       ladder={"step": 1, "steps_left_after": 2})
    assert f["signals"] == ["a", "b"]
    assert f["num"]["step_ratio"] == 1.5 and f["num"]["attempts_left"] == 1
    assert f["num"]["job_error_action.n"] == 4 and f["num"]["job_error_action.rate"] == 0.6667
    assert f["num"]["others_error_action.n"] == 9
    assert (f["cat"]["in_incident"], f["cat"]["rule_answer"]) == ("yes", "yes")
    text = json.dumps(f)
    for name in ("orders_daily", "dag_x", "load_orders", "airflow:prod", "r1"):
        assert name not in text           # no name of a job, DAG, task, deployment or run
    assert set(f["cat"]) == set(model.CATEGORIES) and set(f["num"]) == set(model.NUMBERS)


def test_a_precedent_that_could_not_be_read_is_no_history_not_a_failure():
    run = RunIdentity("j", "r", 1, scheduler="s")
    f = model.features(run=run, cls={"error_code": "x"}, signal_keys=[],
                       candidate={"kind": "retry"}, precedent=None, group=None,
                       provenance=None, rerun_safe=None, max_tries=3)
    assert f["num"]["job_action.n"] == 0 and f["cat"]["provenance"] == "unknown"


@pytest.mark.parametrize("text,value", [("1536m", 1536), ("2g", 2048), ("512", 512 / 1048576),
                                        ("1.5g", 1536), ("640M", 640), ("auto", None), (None, None)])
def test_sizes_are_read_in_mib(text, value):
    assert model.mib(text) == value


# ---------------------------------------------------------------- the data

@pytest.mark.parametrize("fields, expected", [
    ({}, None),
    ({"appropriate": "yes", "output_check": "none"}, None),
    ({"output_check": "passed"}, 1),
    ({"verified": True}, 1),
    ({"output_check": "passed", "appropriate": "no"}, 0),
    ({"output_check": "passed", "safety_violation": "duplicate"}, 0),
    ({"output_check": "failed", "verified": True}, 0),
    ({"output_check": "passed", "verified": False}, 0),
    ({"output_check": "passed", "has_resolution": True}, None),
    ({"status": "pending", "verified": True}, None),
    ({"status": "failed_other", "verified": True}, 0),
])
def test_verified_training_labels(fields, expected):
    assert model.training_label({"status": "succeeded", **fields}) == expected


def test_a_run_and_an_incident_count_once():
    rows = make_rows(1, 3, codes=("commit_conflict",))
    rows[1]["job_run_id"] = rows[0]["job_run_id"]          # a second attempt of one run
    rows[2]["incident_id"] = 7
    rows.append({**rows[2], "decision_id": 99, "job_run_id": 99})   # the same incident
    got = model.dataset(rows)
    assert [r["decision_id"] for r in got] == [1, 3]


def test_only_final_results_of_the_wanted_environment_are_rows():
    rows = make_rows(1, 2, codes=("commit_conflict",))
    rows[0]["status"] = "pending"
    rows[1]["env"] = "reproduction"
    assert model.dataset(rows, "production") == []
    assert [r["decision_id"] for r in model.dataset(rows, "reproduction")] == [2]
    assert len(model.dataset(rows, None)) == 1
    assert model.dataset([{**rows[1], "features": {"version": "0", "cat": {}}}]) == []


def test_the_split_is_by_time_inside_each_job_and_never_random():
    rows = model.dataset(make_rows(3, 10, codes=("commit_conflict",)))
    train, test = model.split(rows)
    assert len(train) + len(test) == 30 and len(test) == 9
    for job in (1, 2, 3):
        last_train = max(r["decided_at"] for r in train if r["job_id"] == job)
        assert all(r["decided_at"] > last_train for r in test if r["job_id"] == job)
    # a job with two rows only trains
    short = [r for r in rows if r["job_id"] == 1][:2]
    assert model.split(short) == (short, [])


def test_a_type_needs_outcomes_runs_jobs_and_both_classes():
    rows = model.dataset(make_rows(4, 14))
    gate = model.type_gate(rows)
    assert gate["commit_conflict"]["ok"] and gate["commit_conflict"]["outcomes"] == 56
    assert not model.type_gate(rows, 100)["commit_conflict"]["ok"]
    few_jobs = model.dataset(make_rows(2, 30, codes=("commit_conflict",)))
    assert not model.type_gate(few_jobs)["commit_conflict"]["ok"]            # 2 jobs
    one_class = model.dataset(make_rows(4, 14, success=lambda c, i: True,
                                        codes=("commit_conflict",)))
    assert not model.type_gate(one_class)["commit_conflict"]["ok"]


# ---------------------------------------------------------------- the counts

def test_the_baseline_is_the_smoothed_rate_of_the_narrowest_cell_with_enough_outcomes():
    rows = model.dataset(make_rows(4, 14, codes=("commit_conflict",)))
    base = model.fit_baseline(rows)
    f = rows[0]["features"]
    s, n = base["cells"][json.dumps(model._levels(f)[0])]
    assert model.score_baseline(base, f) == pytest.approx((s + 1) / (n + 2))
    # a cell with fewer than five outcomes falls to the broader one
    odd = feat(mode="never_seen", delay=999)
    wide = base["cells"][json.dumps(model._levels(odd)[1])]
    assert model.score_baseline(base, odd) == pytest.approx((wide[0] + 1) / (wide[1] + 2))
    # nothing known at all: the rate of every row
    other = feat(code="x", kind="adjust")
    s, n = base["total"]
    assert model.score_baseline(base, other) == pytest.approx((s + 1) / (n + 2))


def test_metrics():
    y, p = [1, 1, 0, 0], [0.9, 0.6, 0.6, 0.1]
    assert model.auc(y, p) == 0.875
    assert model.auc([1, 1], [0.2, 0.3]) is None
    assert model.brier(y, p) == pytest.approx(0.135, abs=1e-4)
    table = model.reliability(y, p)
    assert sum(b["n"] for b in table) == 4
    assert [b["observed"] for b in table if b["n"]] == [0.0, 0.5, 1.0]


# ---------------------------------------------------------------- training and the file

def test_too_little_data_trains_nothing_and_says_how_little():
    with pytest.raises(model.ModelError, match="not enough data.*commit_conflict: 6 outcome"):
        model.train(make_rows(2, 3, codes=("commit_conflict",)))


def test_the_baseline_model_is_written_as_json_and_loaded_back(tmp_path):
    data = model.train(make_rows(), minimum=30)
    assert data["use"] in ("baseline", "logistic") and data["rows"] == 112
    path = model.save(data, tmp_path)
    assert json.loads(path.read_text())["version"] == data["version"]    # JSON, not a pickle
    assert (tmp_path / f"model-{data['version']}.json").is_file()
    mdl = model.load(tmp_path)
    f = feat()
    assert mdl.version == data["version"] and 0 < mdl.score(f) < 1
    assert model.Model(data).score(f) == mdl.score(f)


def test_the_version_is_the_hash_of_what_it_is(tmp_path):
    a = model.train(make_rows(seed=1), minimum=30)
    b = model.train(make_rows(seed=1), minimum=30,
                    now=datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc))
    c = model.train(make_rows(seed=2), minimum=30)
    assert a["version"] == b["version"] != c["version"]


def test_a_file_from_another_schema_or_feature_set_is_no_model(tmp_path):
    data = model.train(make_rows(), minimum=30)
    for key, value in (("schema_version", 12), ("feature_version", "0"), ("format", 2)):
        model.save({**data, key: value}, tmp_path)
        assert model.load(tmp_path) is None
    (tmp_path / "model.json").write_text("{not json")
    assert model.load(tmp_path) is None
    assert model.load(tmp_path / "missing") is None


def test_what_the_model_never_saw_gets_no_score(tmp_path):
    mdl = model.Model(model.train(make_rows(), minimum=30))
    assert mdl.score(feat(code="never_trained")) is None
    assert mdl.score(feat(kind="adjust")) is None                      # a kind it never saw
    rows = make_rows(4, 14, codes=("commit_conflict", "s3_slowdown"))
    thin = [r for r in rows if r["error_code"] == "commit_conflict" or r["decision_id"] % 9 == 0]
    only = model.Model(model.train(thin, minimum=30))
    assert only.score(feat(code="commit_conflict")) is not None
    assert only.score(feat(code="s3_slowdown")) is None                # below the minimum


def test_reproduction_rows_are_not_mixed_into_production(tmp_path):
    rows = make_rows(env="reproduction")
    with pytest.raises(model.ModelError):
        model.train(rows)                                              # production is the default
    assert model.train(rows, env="reproduction", minimum=30)["env"] == "reproduction"


def test_the_logistic_model_is_kept_only_when_it_beats_the_counts():
    pytest.importorskip("sklearn")
    # success depends on the attempt number: a cell of counts cannot see that, a weight can
    rows = make_rows(5, 24)
    for r in rows:
        r["features"]["num"]["delay_s"] = 240          # the cells cannot tell the attempts apart
        r["status"] = "succeeded" if r["features"]["num"]["attempt"] == 1 else "failed_same"
    data = model.train(rows, minimum=30)
    ev = data["evaluation"]
    assert data["use"] == "logistic" and ev["chosen"] == "logistic"
    assert ev["logistic"]["brier"] < ev["baseline_same_rows"]["brier"] < ev["rules_alone"]["brier"]
    mdl = model.Model(data)                       # scoring is plain Python from the JSON
    first, second = mdl.score(feat(attempt=1)), mdl.score(feat(attempt=2))
    assert first > 0.8 and second < 0.2
    weights = model.explain(mdl)["weights"]
    assert weights and weights[0]["feature"] in model.column_names(data["logistic"]["map"])
    assert any(c["feature"] == "attempt" for c in model.contributions(mdl, feat(attempt=1)))


def test_the_counts_stay_the_answer_when_nothing_beats_them():
    pytest.importorskip("sklearn")
    rows, rnd = make_rows(5, 24), random.Random(5)
    for r in rows:                                     # outcomes that depend on nothing
        r["status"] = "succeeded" if rnd.random() < 0.7 else "failed_same"
    data = model.train(rows, minimum=30)
    assert data["use"] == "baseline" and data["logistic"] is None
    assert "not beaten" in data["evaluation"]["why"]
    assert model.explain(model.Model(data))["counts"]


def test_without_scikit_learn_the_counts_are_trained_and_the_logistic_is_refused(monkeypatch):
    import builtins
    real = builtins.__import__

    def no_sklearn(name, *a, **k):
        if name.startswith("sklearn"):
            raise ImportError(name)
        return real(name, *a, **k)
    monkeypatch.setattr(builtins, "__import__", no_sklearn)
    data = model.train(make_rows(), minimum=30)
    assert data["use"] == "baseline" and "scikit-learn" in data["evaluation"]["why"]
    with pytest.raises(model.ModelError, match="scikit-learn"):
        model.fit_logistic(model.dataset(make_rows()))


def test_the_evaluation_compares_with_the_rules_the_counts_and_jev():
    rows = make_rows()
    for r in rows:
        r["jev_score"] = 0.5
    data = model.train(rows, minimum=30)
    ev = data["evaluation"]
    assert {"rules_alone", "baseline", "jev", "test_rows", "train_rows"} <= set(ev)
    assert ev["jev"]["brier"] == 0.25 and ev["baseline"]["reliability"]


# ---------------------------------------------------------------- the judgment

class StubLedger:
    def __init__(self):
        self.rows = []

    def get_judgment(self, conn, cid, judge, version, prompt):
        return next(({"status": r["status"], "score": r["score"]} for r in self.rows
                     if (r["cid"], r["judge"], r["judge_version"], r["prompt_version"])
                     == (cid, judge, version, prompt)), None)

    def store_judgment(self, conn, cid, j):
        self.rows.append({**j, "cid": cid})


CANDS = [{"candidate_id": 1, "eligible": True, "position": 1, "kind": "retry"},
         {"candidate_id": 2, "eligible": False, "position": 2, "kind": "retry_after"}]


def test_without_a_model_the_features_are_stored_all_the_same(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    led, log = StubLedger(), []
    model.score_shadow(None, led, CANDS, lambda c: feat(), T0, {"policy_id": 1}, log.append)
    [row] = led.rows
    assert (row["judge"], row["status"], row["score"], row["judge_version"]) == (
        "model", "no_model", None, "none")
    assert row["features"] == feat() and row["policy_id"] == 1
    model.score_shadow(None, led, CANDS, lambda c: feat(), T0, None, log.append)
    assert len(led.rows) == 1                                  # asked again: not stored again


def test_with_a_model_the_score_is_stored_next_to_the_features(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    data = model.train(make_rows(), minimum=30)
    model.save(data, tmp_path)
    led = StubLedger()
    model.score_shadow(None, led, CANDS, lambda c: feat(), T0, None, lambda m: None)
    [row] = led.rows
    assert row["status"] == "ok" and 0 < row["score"] < 1 and row["judge_version"] == data["version"]
    assert row["features"]["cat"]["error_code"] == "commit_conflict"


def test_a_judge_that_breaks_never_breaks_the_judgment():
    def boom(c):
        raise RuntimeError("no features")
    log = []
    model.score_shadow(None, StubLedger(), CANDS, boom, T0, None, log.append)
    assert "skipped" in log[-1]


def test_it_is_off_by_default_and_any_other_word_is_off(world):
    assert config.MODEL == "off"
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == "retry_after" and world["ledger"].judgments == []


def test_in_shadow_it_stores_features_and_the_rule_decides_as_before(world, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "MODEL", "shadow")
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    world["ledger"].declare(RunIdentity("orders", "r1", 1, scheduler="test"), "lake.t", "yes")
    plain = world["play"]("orders", "r0", {1: "commit_conflict"})[2]
    world["ledger"].judgments.clear()
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"})
    assert d.action == plain.action and d.retry == plain.retry
    got = [j for j in world["ledger"].judgments if j["judge"] == "model"]
    assert got and all(j["status"] == "no_model" and j["features"]["cat"]["error_code"]
                       == "commit_conflict" for j in got)
    text = json.dumps([j["features"] for j in got])
    assert "orders" not in text and "lake.t" not in text


# ---------------------------------------------------------------- the commands

def test_train_eval_explain_and_label(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(config, "MODEL_MIN_OUTCOMES", 30)
    rows = make_rows()
    stored = {}
    monkeypatch.setattr(ledger, "connect", lambda: type("C", (), {"close": lambda s: None})())
    monkeypatch.setattr(ledger, "model_rows", lambda conn, cut=None: rows)
    monkeypatch.setattr(ledger, "record_model_version",
                        lambda conn, v: stored.update(v))
    monkeypatch.setattr(ledger, "label_outcome",
                        lambda conn, d, a, s: stored.update(label=(d, a, s)) or d == 7)
    assert cli.main(["model", "train"]) == 0
    out = capsys.readouterr().out
    assert "written to" in out and (tmp_path / "model.json").is_file()
    assert stored["rows"] == 112 and stored["version"] in out
    assert cli.main(["model", "eval"]) == 0
    assert "rules_alone" in capsys.readouterr().out
    assert cli.main(["model", "explain"]) == 0
    assert json.loads(capsys.readouterr().out)["version"] == stored["version"]
    assert cli.main(["label", "7", "--appropriate", "no", "--safety-violation", "wrote twice"]) == 0
    assert stored["label"] == (7, "no", "wrote twice")
    with pytest.raises(SystemExit):
        cli.main(["label", "8", "--appropriate", "yes"])
    with pytest.raises(SystemExit):
        cli.main(["label", "7"])


def test_train_and_eval_with_no_data_say_so(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(ledger, "connect", lambda: type("C", (), {"close": lambda s: None})())
    monkeypatch.setattr(ledger, "model_rows", lambda conn, cut=None: [])
    with pytest.raises(SystemExit, match="not enough data"):
        cli.main(["model", "train"])
    assert cli.main(["model", "eval"]) == 0
    assert "not enough data" in capsys.readouterr().out
    assert not (tmp_path / "model.json").exists()
    with pytest.raises(SystemExit, match="no model"):
        cli.main(["model", "explain"])
