"""One bigger retry after a confirmed out-of-memory failure, only within a maximum."""
import pytest

from remediator import config, core, jobtypes, model, oom_retry, promotion, verification
from tests.test_workload import feature, rows


@pytest.mark.parametrize("text, mib", [("8g", 8192), ("4096m", 4096), ("", None), ("  ", None),
                                       ("4096", None), ("lots", None), ("0g", None),
                                       ("-2g", None)])
def test_the_maximum_needs_a_unit_and_a_typo_never_allows_a_retry(monkeypatch, text, mib):
    monkeypatch.setattr(config, "OOM_RETRY_MAX", text)
    assert oom_retry.limit_mib() == mib


def test_choose_takes_the_rules_step_or_a_larger_estimate_within_the_maximum():
    assert oom_retry.choose("1g", limit=2048) == ("1g", None)
    assert oom_retry.choose("4g", limit=8192, needed_mib=3000) == ("4g", None)
    assert oom_retry.choose("4g", limit=8192, needed_mib=5000) == ("5g", None)
    assert oom_retry.choose("4g", limit=8192, needed_mib=4300) == ("4352m", None)
    value, why = oom_retry.choose("1g", limit=768)
    assert value is None and "needs 1g, above the maximum of 768m" in why
    value, why = oom_retry.choose("4g", limit=4096, needed_mib=4100)
    assert value is None and "above the maximum" in why
    value, why = oom_retry.choose("4g", limit=65536, needed_mib=20000, rule_top_mib=16384)
    assert value is None and "rule's own ceiling" in why
    assert oom_retry.choose("big", limit=1024)[0] is None


@pytest.mark.parametrize("code, mode, oom", [
    ("heap", "generic_heap", True), ("heap", "gc_overhead", True), ("driver", "driver_heap", True),
    ("skew_partition", "hot_key", True), ("python_mem", "rlimit_memoryerror", True),
    ("driver", "max_result_size", False), ("driver", "driver_only", False),
    ("non_resource", "DIVIDE_BY_ZERO", False), ("unknown", None, False)])
def test_only_memory_that_ran_out_counts_as_confirmed(code, mode, oom):
    spark = jobtypes.get("spark")
    assert spark.memory_oom({"error_code": code, "failure_mode": mode}) is oom
    assert spark.memory_setting("executor.memory")
    assert not spark.memory_setting("conf.spark.sql.shuffle.partitions")


@pytest.fixture
def verified(world, monkeypatch):
    """The run has output verification that certified nothing was written."""
    monkeypatch.setattr(world["ledger"], "verification_for",
                        lambda conn, ids, run: {"result": "pristine", "rc": 1, "authority": True,
                                                "contract": {"target": "x.y.z"}})
    monkeypatch.setattr(verification, "matches", lambda outputs, proof: True)
    monkeypatch.setattr(verification, "absence", lambda proof, outputs: True)
    monkeypatch.setattr(config, "OOM_RETRY_MAX", "64g")
    play = world["play"]
    # a task log names the one spark-submit of the attempt; verification asks for it
    world["play"] = lambda *a, **kw: play(*a, mutate=lambda ev: ev.update(
        task={"submits": [{"rc": 1}]}), **kw)
    real = core.overrides_for          # the wrapper submits a verified job with verifying=True
    monkeypatch.setattr(core, "overrides_for",
                        lambda run, log=print: real(run, log, verifying=True))
    monkeypatch.setattr(core, "record_attempt", lambda *a, **kw: None)
    return world


def test_one_bigger_retry_then_a_person_and_asking_again_changes_nothing(verified):
    jt, submitted, last = verified["play"]("orders", "r1", {1: "skew_agg", 2: "skew_agg",
                                                            3: None})
    first, second = verified["ledger"].decisions
    assert first["action"] == "adjust" and second["action"] == "escalate"
    assert "one memory retry" in second["reason"] and not last.retry
    assert len(submitted) == 2 and submitted[1]          # the bigger value, then no third run
    assert len(verified["ledger"].oom_retries) == 1
    run = core.RunIdentity("orders", "r1", 1, scheduler="test")
    again = core.judge(run, log=lambda m: None)
    assert again.decision_id == first["decision_id"]
    assert len(verified["ledger"].oom_retries) == 1


@pytest.mark.parametrize("maximum, said", [("512m", "above the maximum"), ("", None)])
def test_above_the_maximum_holds_and_no_maximum_changes_nothing(verified, monkeypatch,
                                                              maximum, said):
    monkeypatch.setattr(config, "OOM_RETRY_MAX", maximum)
    verified["play"]("orders", "r1", {1: "skew_agg", 2: None})
    [d] = verified["ledger"].decisions
    assert d["action"] == ("escalate" if said else "adjust")
    assert not said or said in d["reason"]
    assert not verified["ledger"].oom_retries


def test_the_judgment_marks_a_verified_failure_in_the_features(verified, monkeypatch):
    seen = []
    real = model.features
    monkeypatch.setattr(config, "MODEL", "shadow")
    monkeypatch.setattr(model, "features",
                        lambda **kw: seen.append(kw["verified_retry"]) or real(**kw))
    verified["play"]("orders", "r1", {1: "skew_agg", 2: None})
    assert seen and all(seen)


def test_without_verification_the_result_could_not_be_checked_so_no_retry(world, monkeypatch):
    monkeypatch.setattr(config, "OOM_RETRY_MAX", "64g")
    world["play"]("orders", "r1", {1: "skew_agg", 2: None})
    [d] = world["ledger"].decisions
    assert d["action"] == "escalate" and "no output verification" in d["reason"]


def test_a_failure_that_is_not_memory_gets_no_memory_retry(verified):
    verified["play"]("orders", "r1", {1: "ansi_error", 2: None})
    [d] = verified["ledger"].decisions
    assert d["action"] == "escalate" and not verified["ledger"].oom_retries


@pytest.mark.parametrize("stage, lifted", [("scan", True), ("load", False)])
def test_only_a_veto_that_comes_from_an_unverified_size_is_lifted(tmp_path, monkeypatch,
                                                                 stage, lifted):
    model.save(model.train(rows()), tmp_path)
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(config, "OOM_RETRY_MAX", "64g")
    monkeypatch.setattr(promotion, "_approved", lambda *a: True)
    monkeypatch.setattr(promotion, "mode_cap", lambda judge: "auto")
    f = feature(780, stage)                     # between the verified sizes
    stored = [{"candidate_id": 1, "eligible": True, "position": 1}]
    policies = {"model": {"mode": "auto", "t_reject": 0.2, "t_accept": 0.8}}
    scores = {"model": {1: model.load().score(f)}}
    gate = promotion.gate(policies, scores, stored, {}, "heap")
    assert gate.stop                                      # held today
    sug = {"suggest_path": "executor.memory", "suggest_from": "2g", "suggest_to": "4g",
           "original": "2g"}
    why, value, was_lifted = core._memory_retry(
        jobtypes.get("spark"), {"error_code": "heap", "failure_mode": "generic_heap"}, sug,
        {"result": "pristine"}, gate.stop, gate, scores, stored, {}, policies, f,
        {"step_by": {"factor": 2, "max_factor": 8}})
    assert was_lifted is lifted
    if lifted:          # 780 rows against 550 verified at 4g: about 5.75g, rounded up
        assert why is None and value == "5888m"
    else:               # the stage was refused on its own evidence: that stands
        assert why == gate.stop and value is None


def test_the_ledger_gives_a_run_one_memory_retry_even_when_two_judgments_race(conn):
    from remediator import ledger
    from remediator.core import RunIdentity

    def failure(attempt):
        run = RunIdentity("orders", "r1", attempt, scheduler="t", workflow_id="d", task_id="l")
        ids = ledger.ensure_run(conn, run)
        ev = {"app_name": f"a{attempt}", "run_id": f"a{attempt}", "job_name": "orders",
              "state": "FAILED", "failed_at": "2026-12-01T00:00:00+00:00",
              "config": {"conf": {}, "env": {}},
              "unit": {"cluster": "c", "namespace": "n", "uid": f"u{attempt}"}}
        cls = {"error_code": "heap", "failure_mode": "generic_heap", "evidence": ["x"]}
        return ledger.store_failure(conn, ev, cls, {"action": "adjust"}, run, ids), ids

    first, ids = failure(1)
    second, _ = failure(2)
    choice = {"action": "adjust", "reason": "retry", "error_code": "heap",
              "override": ("executor.memory", "1g"), "original": "512m",
              "oom_retry": ("executor.memory", "512m", "1g", 1), "usage": ("FAILED", None, None)}
    row, made = ledger.decide(conn, first, dict(choice))
    assert made and row["action"] == "adjust"
    row, made = ledger.decide(conn, second, {**choice, "oom_retry":
                                             ("executor.memory", "1g", "2g", 2)})
    assert made and row["action"] == "escalate" and "already used" in row["reason"]
    assert ledger.oom_retry_of(conn, ids)["to_value"] == "1g"
    assert len(ledger.read_overrides(conn, ids)) == 1
