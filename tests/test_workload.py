"""Measured batch size can change a score only for comparable, verified retries."""
from __future__ import annotations

import datetime
from functools import partial

import pytest

from remediator import _workload, cli, config, core, model


def feature(n, mode="scan", before="2g", after="4g", safety="yes", verified=False):
    return model.features(
        run=core.RunIdentity("order-job", "day", 1),
        cls={"error_code": "heap", "failure_mode": mode},
        signal_keys=["capacity"], candidate={"kind": "adjust", "target_path": "memory",
        "from_value": before, "to_value": after, "position": 1},
        precedent=None, group=None, provenance="by_name", rerun_safe=safety,
        max_tries=2, env="production", input_rows=n, verified_retry=verified,
    )


def rows(**extra):
    history = []
    for day in range(20):
        for job, mode in enumerate(("scan", "export", "convert", "load")):
            ok = job < 2
            f = feature((400 if ok else 1200) + day % 4 * 50, mode, **extra)
            i = len(history)
            ts = datetime.datetime(2026, 1, 1) + datetime.timedelta(hours=i)
            history.append(dict(job_id=job, job_run_id=i, decision_id=i, decided_at=ts,
                                observed_at=ts + datetime.timedelta(seconds=15),
                                features=f, error_code="heap", env="production",
                                status="succeeded" if ok else "failed_same",
                                output_check="passed" if ok else "none"))
    return history


def test_size_generalizes_across_known_stages_but_not_to_other_workloads(tmp_path):
    data = model.train(rows())
    assert data["evaluation"]["workload_profiles"] == 1
    assert data["evaluation"]["baseline"]["workload_matches"] == 24
    model.save(data, tmp_path)
    mdl = model.load(tmp_path)
    assert mdl.score(feature(1300, "scan")) < 0.2
    assert mdl.score(feature(500, "load")) > 0.8
    assert mdl.score(feature(500, "load", "2048m", "4096m")) > 0.8
    assert mdl.score(feature(500, "load", "4g", "8g")) < 0.2
    assert mdl.score(feature(500, "load", safety="unknown")) < 0.2
    assert mdl.score(feature(500, "load", "2", "4")) < 0.2
    assert model.explain(mdl)["workload"]
    model.save({**data, "format": model.FORMAT}, tmp_path)
    assert model.load(tmp_path) is None


def test_a_verified_job_declared_unsafe_to_rerun_gets_a_size_plan():
    """A verified job must be declared rerun_safe: "no"; verification is what makes the
    failed attempt safe to retry, so its sizes count."""
    base = model.fit_baseline(model.dataset(rows(safety="no", verified=True)))
    plan = _workload.size_plan(base, feature(780, "scan", safety="no", verified=True))
    assert (plan["verified_rows"], plan["scaled_mib"]) == (550, 5888)
    assert "workload" not in model.fit_baseline(model.dataset(rows(safety="no")))
    assert _workload.size_plan(base, feature(780, "scan", safety="no")) is None


@pytest.mark.parametrize("field", ["env", "job_type", "target_path", "failure_mode"])
def test_new_family_does_not_inherit_volume_profile(field):
    data = model.fit_baseline(model.dataset(rows()))
    f = feature(500, "load")
    f["cat"][field] = "other"
    assert model.score_baseline(data, f) == model.score_baseline(
        dict(data, workload={}), f)


@pytest.mark.parametrize("size", [None, 0, 1, 399])
def test_unobserved_ranges_preserve_existing_score(size):
    base = model.fit_baseline(model.dataset(rows()))
    f = feature(size, "load")
    assert model.score_baseline(base, f) == model.score_baseline(dict(base, workload={}), f)


def test_sizes_between_or_above_verified_ranges_are_not_guessed():
    base = model.fit_baseline(model.dataset(rows()))
    plain = dict(base, workload={})
    for size in (600, 780, 1199):          # between the largest success and smallest failure
        f = feature(size, "scan")
        assert model.score_baseline(base, f) == 0.5          # no evidence: the prior
        assert model.score_baseline(plain, f) > 0.9          # the old cell rate approved it
        # a stage that was already refused stays refused: the gap only ever lowers a score
        low = feature(size, "load")
        assert model.score_baseline(base, low) == model.score_baseline(plain, low) < 0.1
        plan = model._workload.size_plan(base, f)
        assert plan["where"] == "gap" and plan["verified_rows"] == 550
        assert plan["chunks"] == -(-size // 550)
        assert plan["scaled_mib"] % 256 == 0 and plan["scaled_mib"] >= 4096 * size // 550
    f = feature(99999, "scan")                               # larger than any failure
    assert model.score_baseline(plain, f) > 0.9 > 0.1 > model.score_baseline(base, f)
    assert model._workload.size_plan(base, f)["where"] == "above"
    assert model._workload.size_plan(base, feature(500, "scan")) is None   # verified
    assert model._workload.size_plan(base, feature(780, "other")) is None  # unknown stage
    assert model._workload.size_plan(base, feature(None, "load")) is None


@pytest.mark.parametrize("invalid", [-1, True, 1.0, 2**63, "123"])
def test_invalid_measurements_rejected_before_work(invalid):
    with pytest.raises(ValueError, match="input_rows"):
        feature(invalid)
    with pytest.raises(ValueError, match="input_rows"):
        core.judge(core.RunIdentity("job", "day", 1), input_rows=invalid)


def test_insufficient_conflicting_late_or_reversed_evidence_disables_transfer():
    for history in [rows()[:20], [r for r in rows() if r["job_id"] != 1]]:
        assert "workload" not in model.fit_baseline(model.dataset(history))
    for i in (1, -1):
        history = rows()
        history[i]["features"]["num"]["input_rows"] = 1250 if i == 1 else 400
        assert "workload" not in model.fit_baseline(model.dataset(history))
    history = rows()
    for r in history:
        r["observed_at"] = history[-1]["decided_at"]
    assert "workload" not in model.fit_baseline(model.dataset(history))
    history = rows()
    for r in history:
        r["features"]["num"]["input_rows"] = 2000 - r["features"]["num"]["input_rows"]
    assert "workload" not in model.fit_baseline(model.dataset(history))


def test_unmeasured_runs_retain_legacy_model_format():
    history = rows()
    for r in history:
        r["features"] = feature(None, r["features"]["cat"]["failure_mode"])
    data = model.train(history)
    assert data["format"] == model.FORMAT
    assert "workload" not in data["baseline"]


def test_count_reaches_the_judgment_without_changing_shadow_action(world, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "MODEL", "shadow")
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(core, "judge", partial(core.judge, input_rows=417))
    world["ledger"].declare(core.RunIdentity("orders", "r1", 1, scheduler="test"), "t", "yes")
    _, _, d = world["play"]("orders", "r1", {1: "driver_broadcast"})
    assert d.action == "adjust"
    [record] = [j for j in world["ledger"].judgments if j["judge"] == "model"]
    assert record["features"]["num"]["input_rows"] == 417
    assert record["status"] == "no_model"


def test_cli_passes_pre_retry_count(monkeypatch):
    seen = []
    def run(identity, *, input_rows):
        seen.append(input_rows)
        return identity
    monkeypatch.setattr(core, "judge", run)
    assert cli.main(["judge", "demo", "d1", "1", "--input-rows", "123"]) == 0
    with pytest.raises(SystemExit):
        cli.main(["judge", "demo", "d1", "1", "--input-rows", "-1"])
    assert seen == [123]


def test_a_held_batch_of_unverified_size_tells_the_person_what_is_possible(tmp_path, monkeypatch):
    model.save(model.train(rows()), tmp_path)
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    note = core._size_note(feature(780, "scan"))
    assert "780 rows falls between the verified sizes" in note
    assert "verified up to 550 rows" in note and "2 chunk(s) of at most 550" in note
    assert "partitioned" in note and "untested" in note
    assert "larger than any size that fit" in core._size_note(feature(5000, "scan"))
    assert core._size_note(feature(500, "scan")) == ""      # verified: nothing to say
    assert core._size_note(feature(None, "scan")) == core._size_note(None) == ""
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path / "missing")
    assert core._size_note(feature(780, "scan")) == ""      # no model, no note, no error
