"""The offline evaluation of the Jev question: that the live code builds its states and
what the measures say. Nothing here calls Jev.

The evaluation set itself is private (REMEDIATOR_JEV_EVAL, default private/jev_eval.json)
and not in the repository. The logic is tested on a few cases written here; the tests
about the set are skipped when it is absent.
"""
import json

import pytest

from remediator import jev, jev_eval
from tests.conftest import FakeJev

ZERO = {"succeeded": 0, "failed_same": 0, "failed_other": 0}
SCOPES = ("job_error_action", "job_error_value", "job_action", "job_value",
          "others_error_action", "others_error_value", "run_value")


def case(cid, job, split, label, source="observed", record=None, kind="adjust"):
    """One made-up case in the shape build() writes."""
    candidate = {"kind": kind, "target_path": "executor.memory" if kind == "adjust" else None,
                 "from_value": "640m" if kind == "adjust" else None,
                 "to_value": "1g" if kind == "adjust" else None, "delay_s": None}
    return {"id": cid, "job": job, "split": split, "source": source, "label": label,
            "basis": "succeeded" if label else "failed_same",
            "facts": {"attempt": 1, "error_code": "heap", "failure_mode": "shuffle_spill",
                      "signals": ["exit_code=52", "log.jvm_oom"], "max_tries": 3, "group": None,
                      "evidence": {"spill_to_task_heap": "over_2x", "heap_peak_to_limit": "unknown"},
                      "candidate": candidate,
                      "ladder": {"step": 3, "steps": 5, "steps_left_after": 2} if kind == "adjust"
                      else None,
                      "precedent": {s: dict(record or ZERO) if s == "job_value" else dict(ZERO)
                                    for s in SCOPES}}}


SMALL = [
    case("a1", "job_a", "dev", 1, record={**ZERO, "succeeded": 2}),
    case("a2", "job_a", "dev", 0, source="derived", kind="retry"),
    case("b1", "job_b", "held_out", 1, record={**ZERO, "succeeded": 1}),
    case("b2", "job_b", "held_out", 0, record={**ZERO, "failed_same": 2}),
]
HAVE = jev_eval.FILE.is_file()
needs_set = pytest.mark.skipif(not HAVE, reason=f"no evaluation set at {jev_eval.FILE}")
CASES = json.loads(jev_eval.FILE.read_text())["cases"] if HAVE else []


# ---------------------------------------------------------------- logic, on made-up cases

def test_a_case_is_asked_with_the_state_a_live_judgment_builds():
    fake = FakeJev(lambda state: 0.9 if "completed" in
                   state["track_record"]["this_exact_change_on_this_job"] else 0.2)
    answers = jev_eval.replay(SMALL, fake, log=pytest.fail)
    assert [a["status"] for a in answers] == ["ok"] * 4
    assert all(set(s) == {"failure", "candidate", "track_record"} for s in fake.states)
    assert fake.states[0]["candidate"]["action"] == "change executor.memory from 640m to 1g and re-run"
    assert fake.states[0]["track_record"]["this_exact_change_on_this_job"] == "completed 2 of 2 times"
    assert fake.states[1]["candidate"]["action"] == "re-run immediately with no change"
    assert fake.states[3]["track_record"]["this_exact_change_on_this_job"] == "failed again 2 of 2 times"
    rep = jev_eval.report(SMALL, answers)
    assert {k: v["n"] for k, v in rep.items()} == {
        "all": 4, "dev": 2, "held_out": 2, "observed": 3, "derived": 1, "held_out_observed": 2}
    assert rep["all"]["auc"] == rep["held_out"]["auc"] == 1.0


def test_a_state_with_free_text_is_not_sent():
    leaky = case("x", "job_a", "dev", 1)
    leaky["facts"]["signals"] = ["s3a://bucket/path"]
    fake = FakeJev()
    said = []
    [answer] = jev_eval.replay([leaky], fake, log=said.append)
    assert (answer["status"], answer["score"], fake.states) == ("not_sent", None, [])
    assert said and "s3a" not in said[0]


def test_jobs_are_split_by_name():
    jobs = ["c", "a", "d", "b"]
    assert [jev_eval.split(j, jobs) for j in sorted(jobs)] == ["dev", "held_out", "dev", "held_out"]


def test_auc_and_spread():
    assert jev_eval.auc([0.9, 0.8, 0.2, 0.1], [1, 1, 0, 0]) == 1.0
    assert jev_eval.auc([0.1, 0.2, 0.8, 0.9], [1, 1, 0, 0]) == 0.0
    assert jev_eval.auc([0.5, 0.5, 0.5], [1, 0, 0]) == 0.5           # ties count half
    assert jev_eval.auc([0.5, 0.6], [1, 1]) is None                  # one class: no measure
    m = jev_eval.metrics([0.9, 0.7, 0.3, 0.1], [1, 1, 0, 0])
    assert (m["n"], m["completed"], m["failed"], m["auc"]) == (4, 2, 2, 1.0)
    assert (m["mean_completed"], m["mean_failed"], m["min"], m["max"]) == (0.8, 0.2, 0.1, 0.9)


def test_the_default_place_of_the_set_is_ignored_by_git():
    """The default place is a folder .gitignore names; another one is said by a setting."""
    from remediator import config
    assert jev_eval.FILE == config.JEV_EVAL_FILE
    ignored = (config.ROOT / ".gitignore").read_text().splitlines()
    assert "private/" in ignored


# ---------------------------------------------------------------- the private set, if here

@needs_set
def test_the_set_is_labeled_and_says_where_each_label_comes_from():
    assert len(CASES) >= 40 and len({c["id"] for c in CASES}) == len(CASES)
    assert {c["source"] for c in CASES} == {"observed", "derived"}
    assert all(c["label"] in (0, 1) and c["basis"] for c in CASES)
    observed = [c for c in CASES if c["source"] == "observed"]
    assert all((c["basis"] == "succeeded") == bool(c["label"]) for c in observed)
    for split in ("dev", "held_out"):                  # both halves can be measured
        assert {c["label"] for c in CASES if c["split"] == split} == {0, 1}


@needs_set
def test_a_job_is_in_one_half_only():
    halves = {}
    for c in CASES:
        halves.setdefault(c["job"], set()).add(c["split"])
    assert all(len(h) == 1 for h in halves.values())
    jobs = sorted(halves)
    assert all(halves[j] == {jev_eval.split(j, jobs)} for j in jobs)


@needs_set
def test_the_set_holds_no_text_a_job_wrote_and_every_case_can_be_sent():
    for c in CASES:
        assert jev.unsafe_strings(c["facts"]) == [], c["id"]
    fake = FakeJev()
    answers = jev_eval.replay(CASES, fake, log=pytest.fail)
    assert len(fake.states) == len(CASES) and all(a["status"] == "ok" for a in answers)
