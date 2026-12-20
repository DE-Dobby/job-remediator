"""The promotion gate: shadow -> suggest -> auto, on the in-memory ledger. The policy store,
the replay check and rollback run against a real Postgres in test_promotion_db.py.

The property that matters: in suggest a judge can only make a decision more careful, and in
no mode can it get past the code's own checks (re-run safety, eligibility, caps)."""

import pytest

from remediator import config, jev, notify, promotion
from remediator.core import RunIdentity
from tests.conftest import FakeJev

ORDERS = "lake.sales.orders"
ALT = "after waiting 120 seconds"
POLICY = {"policy_id": 7, "t_reject": 0.2, "t_accept": 0.8}


SCORER = {"jev": (FakeJev.model, jev.PROMPT_VERSION)}
ERROR = "commit_conflict"


def approved():
    proof = {**POLICY, "passes": True, "scope": ERROR, "judge": "jev", "env": config.ENV,
             "replay_version": promotion.REPLAY_VERSION, "judge_version": FakeJev.model,
             "prompt_version": jev.PROMPT_VERSION}
    return {**POLICY, "mode": "auto", "scope": ERROR, "approval": proof}


def policy(world, mode, **kw):
    world["ledger"].policy = {**(approved() if mode == "auto" else POLICY), "mode": mode, **kw}


def declare(world, job, safe="yes"):
    world["ledger"].declare(RunIdentity(job, "r1", 1, scheduler="test"), ORDERS, safe)


def jev_says(rule_score, alt_score=None):
    """A Jev that scores the rule's own candidate and the 120 s alternative."""
    return FakeJev(lambda state: (alt_score if ALT in state["candidate"]["action"] else rule_score))


def decision(world):
    return world["ledger"].decisions[-1]


# ---------------------------------------------------------------- gate(), alone

def cands(*eligible):
    return [{"candidate_id": i + 1, "position": i + 1, "eligible": e, "kind": "retry_after",
             "delay_s": 100 + i} for i, e in enumerate(eligible)]


def pol(mode, judge_policy=None):
    return {**POLICY, "mode": mode, **(judge_policy or {})}


def test_shadow_and_a_policy_without_thresholds_do_nothing():
    c = cands(True, True)
    assert promotion.gate({"jev": pol("shadow")}, {"jev": {1: 0.0, 2: 0.0}}, c) == promotion.Gate()
    assert promotion.gate({"jev": {"mode": "suggest", "t_reject": None, "t_accept": None}},
                          {"jev": {1: 0.0}}, c) == promotion.Gate()


def test_suggest_rejects_only_the_rules_answer_and_never_chooses():
    c = cands(True, True)
    g = promotion.gate({"jev": pol("suggest")}, {"jev": {1: 0.1, 2: 0.99}}, c)
    assert g.stop and "jev judge rejects" in g.stop and g.chosen is None
    for scores in ({1: 0.5, 2: 0.99}, {1: 0.99, 2: 0.0}, {1: None, 2: 0.99}, {}):
        assert promotion.gate({"jev": pol("suggest")}, {"jev": scores}, c) == promotion.Gate()


def test_auto_only_filters_the_observed_rule_candidate():
    def decide(scores):
        return promotion.gate({"jev": approved()}, {"jev": scores}, cands(True, True),
                              SCORER, ERROR)
    assert decide({1: 0.9, 2: 0.9}) == promotion.Gate()
    for alt in (0.5, 0.9):
        g = decide({1: 0.5, 2: alt})
        assert g.chosen is None and g.stop and "did not accept" in g.stop
    assert decide({1: 0.1, 2: 0.9}).stop
    assert decide({1: None, 2: 0.99}) == promotion.Gate()
    assert decide({}) == promotion.Gate()


def test_auto_reverts_to_the_rules_when_proof_does_not_match():
    def decide(policy, versions=SCORER, error=ERROR):
        return promotion.gate({"jev": policy}, {"jev": {1: 0.1}}, cands(True), versions, error)
    p = approved()
    assert decide(p).stop
    for key, value in (("mode", "shadow"), ("active", False), ("t_accept", 0.7),
                       ("policy_id", 2), ("scope", "all"), ("approval", None)):
        assert decide({**p, key: value}) == promotion.Gate()
    for key, value in (("passes", False), ("replay_version", 1), ("env", "wrong"),
                       ("scope", "other"), ("judge", "model"), ("prompt_version", "other")):
        assert decide({**p, "approval": {**p["approval"], key: value}}) == promotion.Gate()
    assert decide(p, {"jev": ("retrained", jev.PROMPT_VERSION)}) == promotion.Gate()
    assert decide(p, {}) == promotion.Gate()
    assert decide(p, error="other") == promotion.Gate()


def test_an_ineligible_candidate_is_never_chosen():
    for enabled in (True, False):
        g = promotion.gate({"jev": approved()}, {"jev": {1: 0.5, 2: 0.99}},
                           cands(enabled, False), SCORER, ERROR)
        assert g.chosen is None and bool(g.stop) == enabled


def test_several_judges_can_only_tighten_each_other():
    c = cands(True, True)
    both = {"jev": approved(), "llm": pol("suggest")}
    g = promotion.gate(both, {"jev": {1: 0.5, 2: 0.9}, "llm": {1: 0.5}}, c, SCORER, ERROR)
    assert g.chosen is None and g.stop
    g = promotion.gate(both, {"jev": {1: 0.9}, "llm": {1: 0.1}}, c, SCORER, ERROR)
    assert g.stop and "llm judge rejects" in g.stop


def test_the_small_model_never_acts_past_REMEDIATOR_MODEL(monkeypatch):
    c = cands(True, True)
    scores = {"model": {1: 0.1, 2: 0.9}}
    for word, acts in (("off", False), ("shadow", False), ("suggest", True), ("auto", True)):
        monkeypatch.setattr(config, "MODEL", word)
        got = promotion.gate({"model": pol("suggest")}, scores, c)
        assert bool(got.stop) is acts, word
    monkeypatch.setattr(config, "MODEL", "suggest")
    p = approved()
    p["approval"].update(judge="model", judge_version="trained", prompt_version="1")
    args = ({"model": p}, {"model": {1: 0.5, 2: 0.9}}, c, {"model": ("trained", "1")}, ERROR)
    assert promotion.gate(*args) == promotion.Gate()
    monkeypatch.setattr(config, "MODEL", "auto")
    assert promotion.gate(*args).stop


# ---------------------------------------------------------------- in the flow

def test_suggest_escalates_what_the_rules_would_rerun_when_the_judge_rejects(world):
    declare(world, "orders")
    policy(world, "suggest")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.1, 0.9))
    assert (d.action, d.retry, d.applied, d.delay_s) == ("escalate", False, None, None)
    assert "jev judge rejects this re-run" in d.reason and "mode suggest" in d.reason
    dec = decision(world)
    assert (dec["decided_by"], dec["mode"], dec["candidate_id"], dec["action"]) == (
        "jev", "suggest", None, "escalate")
    assert world["ledger"].outcomes[dec["decision_id"]] == "not_run"


def test_suggest_leaves_the_rules_answer_when_the_judge_does_not_reject(world):
    declare(world, "orders")
    policy(world, "suggest")
    for i, (rule, alt) in enumerate([(0.9, 0.0), (0.5, 0.99), (0.21, 0.99)]):
        _, _, d = world["play"]("orders", f"r{i}", {1: "commit_conflict"}, jev=jev_says(rule, alt))
        assert d.action == "retry_after" and d.delay_s >= 240, (rule, alt)
        assert decision(world)["decided_by"] == "rule" and decision(world)["mode"] == "suggest"
    declare(world, "other")                         # a fourth run of one job would be 'recurring'
    world["play"]("other", "rx", {1: "commit_conflict"}, jev=FakeJev(RuntimeError("down")))
    assert decision(world)["action"] == "retry_after"           # no answer: the rule


@pytest.mark.parametrize("fixture, job", [
    ("commit_conflict", "orders"), ("auth_expired", "loader"), ("s3_slowdown", "loader2"),
    ("skew_agg", "agg"), ("udf_oom_killed", "udf")])
@pytest.mark.parametrize("mode", ["suggest", "auto"])
@pytest.mark.parametrize("rule_score, alt_score", [(0.0, 0.0), (0.5, 0.5), (0.99, 0.99),
                                                   (0.1, 0.99), (0.5, 0.99)])
def test_a_judge_never_makes_a_decision_less_careful_than_the_rules_own(
        world, fixture, job, mode, rule_score, alt_score):
    declare(world, job)
    policy(world, "shadow")
    base = world["play"](job, "base", {1: fixture}, jev=jev_says(rule_score, alt_score))[2]
    policy(world, mode)
    got = world["play"](job, "gated", {1: fixture}, jev=jev_says(rule_score, alt_score))[2]
    assert got.action == base.action or got.action == "escalate"
    if base.action == "escalate":
        assert got.action == "escalate"
    if mode == "suggest":                          # suggest cannot even change a re-run's kind
        assert got.action in (base.action, "escalate")
        assert got.applied == base.applied or got.action == "escalate"


@pytest.mark.parametrize("mode", ["suggest", "auto"])
@pytest.mark.parametrize("safe, refused", [("no", "declared_unsafe"), ("unknown", "not_declared_safe")])
def test_rerun_safety_comes_first_whatever_the_judge_says(world, monkeypatch, mode, safe, refused):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    declare(world, "orders", safe)
    policy(world, mode)
    fake = jev_says(0.99, 0.99)
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    assert d.action == "escalate"
    assert decision(world)["rerun_refused"] == refused and decision(world)["decided_by"] == "rule"


@pytest.mark.parametrize("mode", ["suggest", "auto"])
def test_an_escalating_rule_stays_escalated_and_a_judge_is_not_asked(world, mode):
    policy(world, mode)
    fake = jev_says(0.99, 0.99)
    _, _, d = world["play"]("job", "r1", {1: "path_not_found"}, jev=fake)
    assert d.action == "escalate" and fake.states == []


def test_the_attempt_cap_still_applies_in_auto(world):
    declare(world, "orders")
    policy(world, "auto")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict", 2: "commit_conflict",
                                              3: "commit_conflict"}, jev=jev_says(0.99, 0.99))
    assert d.action == "escalate" and "maximum" in d.reason or "not transient" in d.reason


def test_auto_refuses_an_unmeasured_alternative(world):
    declare(world, "orders")
    policy(world, "auto")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.5, 0.9))
    assert (d.action, d.delay_s) == ("escalate", None)
    dec = decision(world)
    assert (dec["decided_by"], dec["mode"], dec["candidate_id"]) == ("jev", "auto", None)
    assert "did not accept" in d.reason


def test_auto_escalates_what_no_candidate_accepted_and_keeps_the_rule_when_it_is_accepted(world):
    declare(world, "orders")
    policy(world, "auto")
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.5, 0.5))
    assert d.action == "escalate" and "did not accept" in d.reason
    _, _, d = world["play"]("orders", "r2", {1: "commit_conflict"}, jev=jev_says(0.95, 0.1))
    assert d.action == "retry_after" and d.delay_s >= 240 and decision(world)["decided_by"] == "rule"
    _, _, d = world["play"]("orders", "r3", {1: "commit_conflict"}, jev=FakeJev(RuntimeError("x")))
    assert d.action == "retry_after"                       # unresolved for all: as if no judge


def test_observing_never_gates(world, monkeypatch, evidence):
    from remediator import core, jobtypes
    from tests.conftest import FixtureJobType
    declare(world, "orders")
    policy(world, "auto")
    jt = FixtureJobType(evidence, {1: "commit_conflict"})
    monkeypatch.setattr(jobtypes, "get", lambda name: jt)
    run = RunIdentity("orders", "w", 1, scheduler="test")
    jt.submit(run, {})
    core.judge(run, log=lambda m: None, jev_client=jev_says(0.0, 0.0), record_only=True)
    assert decision(world)["action"] == "retry_after" and decision(world)["mode"] == "observe"


def test_a_gate_that_breaks_leaves_the_rules_answer(world, monkeypatch):
    declare(world, "orders")
    policy(world, "suggest")
    monkeypatch.setattr(promotion, "gate", lambda *a: (_ for _ in ()).throw(RuntimeError("x")))
    _, _, d = world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.0, 0.0))
    assert d.action == "retry_after" and any("promotion gate skipped" in l for l in world["log"])


def test_the_decision_mode_is_the_strongest_the_judges_are_in(world):
    declare(world, "orders")
    policy(world, "suggest")
    world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.9, 0.9))
    assert decision(world)["mode"] == "suggest"
    policy(world, "shadow")
    world["play"]("orders", "r2", {1: "commit_conflict"}, jev=jev_says(0.9, 0.9))
    assert decision(world)["mode"] == "shadow"


def test_a_rejection_is_told_to_a_person(world, hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    monkeypatch.setattr(notify, "_already_sent", lambda *a: False)
    monkeypatch.setattr(notify, "_sent_last_hour", lambda *a: 0)
    monkeypatch.setattr(notify, "_record", lambda *a: None)
    declare(world, "orders")
    policy(world, "suggest")
    world["play"]("orders", "r1", {1: "commit_conflict"}, jev=jev_says(0.05, 0.9))
    [_] = hook.requests
    assert hook.json()["event"] == "escalate" and "jev judge rejects" in hook.json()["why"]


def test_the_small_model_scores_in_suggest_and_auto_too(world, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    declare(world, "orders")
    for word in ("suggest", "auto"):
        monkeypatch.setattr(config, "MODEL", word)
        world["ledger"].judgments.clear()
        world["play"]("orders", f"r-{word}", {1: "commit_conflict"})
        assert any(j["judge"] == "model" for j in world["ledger"].judgments), word
