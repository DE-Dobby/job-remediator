"""The policy store, the replay check, rollback and the notification ledger against a real
Postgres (see test_ledger_db.py for how to point the tests at one)."""
import json

import pytest

from remediator import cli, config, core, ledger, model, notify, promotion
from remediator.core import RunIdentity
from tests.conftest import FakeJev
from tests.postgres import DSN, SQL

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
ALT = "after waiting 120 seconds"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("REMEDIATOR_NOTIFY", "REMEDIATOR_NOTIFY_SLACK_URL", "REMEDIATOR_NOTIFY_WEBHOOK_URL",
                 "REMEDIATOR_PROMOTE_MIN_N", "REMEDIATOR_PROMOTE_MAX_UNSAFE",
                 "REMEDIATOR_NOTIFY_MAX_PER_HOUR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("REMEDIATOR_ENV_FILE", "/dev/null")
    monkeypatch.setattr(config, "JEV_MODEL", FakeJev.model)
    monkeypatch.setattr(config, "ENV", "production")


def rows(db, sql, *params):
    return db["q"](sql, *params)


def play_scored(db, job, rule_score, outcome, alt=0.5):
    """One failed run whose next attempt `outcome`s: 'succeeded' or 'failed_same'. Returns
    the first decision's id."""
    fake = FakeJev(lambda s: alt if ALT in s["candidate"]["action"] else rule_score)
    script = {1: "commit_conflict", 2: None if outcome == "succeeded" else "commit_conflict"}
    db["play"](job, "r1", script, jev=fake)
    return rows(db, """SELECT d.decision_id FROM decision d JOIN failures f USING (failure_id)
                       JOIN job j USING (job_id) WHERE j.job_name = %s
                       ORDER BY d.decision_id LIMIT 1""", job)[0][0]


def history_replay(db, cases):
    """Record decisions of several jobs: [(rule_score, outcome, label)] -> decision ids."""
    ids = []
    for i, (score, outcome, label) in enumerate(cases):
        did = play_scored(db, f"job{i}", score, outcome)
        if label:
            ledger.label_outcome(db["conn"], did, *label)
        ids.append(did)
    return ids


# ---------------------------------------------------------------- the schema

def test_the_migration_can_run_again_and_keeps_one_active_policy_per_judge(db):
    for name in ("05-ops-migrate-ontology.sql", "20-ops-migrate-notify-promotion.sql",
                 "05-ops-migrate-ontology.sql", "20-ops-migrate-notify-promotion.sql"):
        with db["conn"].cursor() as cur:
            cur.execute((SQL / name).read_text())
        db["conn"].commit()
    [(index,)] = rows(db, "SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema() AND indexname = 'cascade_policy_one_active'")
    assert "(scope, judge)" in index
    assert rows(db, "SELECT scope, judge, mode, active FROM cascade_policy") == [
        ("all", "jev", "shadow", True)]


# ---------------------------------------------------------------- set, show, history

def test_set_makes_a_new_version_and_the_history_says_who_and_when(db):
    conn = db["conn"]
    out = promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8, by="kim",
                               note="first look")
    assert out["changed"] and out["previous"] is None
    assert promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8)["changed"] is False
    promotion.set_policy(conn, "commit_conflict", "jev", t_reject=0.3, by="kim")   # mode stays
    active = promotion.show(conn, "commit_conflict")
    assert [(p["judge"], p["mode"], p["t_reject"], p["t_accept"]) for p in active] == [
        ("jev", "suggest", pytest.approx(0.3), pytest.approx(0.8))]
    assert rows(db, "SELECT count(*) FROM cascade_policy WHERE scope = 'commit_conflict'") == [(2,)]
    h = promotion.history(conn, "commit_conflict")
    assert [(x["action"], x["mode"], x["changed_by"], x["forced"]) for x in h] == [
        ("set", "suggest", "kim", False), ("set", "suggest", "kim", False)]
    assert h[1]["note"] == "first look" and h[0]["prev_policy_id"] == h[1]["policy_id"]
    # the judge's own row wins over 'all', and another judge has its own
    assert ledger.active_policy(conn, "commit_conflict")["mode"] == "suggest"
    assert ledger.active_policy(conn, "s3_slowdown")["mode"] == "shadow"          # the 'all' row
    assert ledger.active_policy(conn, "commit_conflict", "llm") is None
    promotion.set_policy(conn, "commit_conflict", "llm", "shadow")
    assert ledger.active_policy(conn, "commit_conflict", "llm")["mode"] == "shadow"


@pytest.mark.parametrize("args, why", [
    (("nonsense", "jev", "suggest", 0.2, 0.8), "unknown error type"),
    (("commit_conflict", "jev", "suggest", None, None), "needs thresholds"),
    (("commit_conflict", "jev", "suggest", 0.8, 0.2), "0 <= t_reject < t_accept <= 1"),
    (("commit_conflict", "jev", "shadow", 0.2, None), "both"),
    (("commit_conflict", "jev", "loud", 0.2, 0.8), "mode must be"),
    (("commit_conflict", "gpt", "suggest", 0.2, 0.8), "judge must be"),
    (("all", "jev", "auto", 0.2, 0.8), "one error type at a time"),
])
def test_an_invalid_change_is_refused_and_leaves_nothing_behind(db, args, why):
    with pytest.raises(promotion.PolicyError, match=why):
        promotion.set_policy(db["conn"], *args)
    assert rows(db, "SELECT count(*) FROM cascade_policy") == [(1,)]
    assert rows(db, "SELECT count(*) FROM policy_history") == [(0,)]


# ---------------------------------------------------------------- the replay

CASES = [  # (the rule's candidate's score, what followed, label)
    (0.9, "succeeded", None), (0.9, "succeeded", None), (0.85, "failed_same", None),
    (0.5, "succeeded", None), (0.5, "failed_same", None), (0.1, "failed_same", None),
    (0.1, "succeeded", None), (0.05, "failed_same", None)]


def test_check_replays_the_judgments_against_what_followed(db):
    history_replay(db, CASES)
    r = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8)
    assert r["n"] == 8
    # suggest: rejects are scores <= 0.2 (three failed again, one worked)
    assert r["suggest"] == {"escalated": 3, "saved": 2, "cost": 1, "allowed": 5,
                            "unsafe_allows": 0, "failed_allows": 2}
    # auto: accepted are scores >= 0.8 (three; one failed again)
    assert r["auto"] == {"accepted": 3, "escalated": 5, "saved": 3, "cost": 2,
                         "unsafe_allows": 0, "failed_allows": 1, "unreviewed": 3,
                         "unverified": 2, "verified": 0}
    assert r["passes"] is False and "only 8 replayed decision(s), at least 50 needed" in r["reasons"]
    text = promotion.format_check(r)
    assert "n = 8" in text and "REFUSED" in text and "no outcome here is labelled" in text


def test_unsafe_allows_are_what_a_person_labelled_and_a_judge_would_have_let_go(db, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MIN_N", "8")
    cases = list(CASES)
    cases[0] = (0.9, "succeeded", ("no", "wrote twice"))         # accepted, then unsafe
    cases[7] = (0.05, "failed_same", ("no", "wrote twice"))       # rejected: would have been avoided
    history_replay(db, cases)
    r = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8)
    assert (r["auto"]["unsafe_allows"], r["suggest"]["unsafe_allows"], r["labelled"]) == (1, 1, 2)
    assert not r["passes"] and "1 unsafe allow(s), at most 0 allowed" in r["reasons"]
    # Rejecting every candidate does not prove auto works.
    r2 = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.95)
    assert r2["auto"]["unsafe_allows"] == 0 and not r2["passes"]


def test_check_needs_thresholds_and_only_counts_what_was_judged_and_finished(db):
    with pytest.raises(promotion.PolicyError, match="no thresholds"):
        promotion.check(db["conn"], "commit_conflict")
    play_scored(db, "only_pending", 0.9, "failed_same")                 # outcome of the first: failed_same
    db["play"]("nojudge", "r1", {1: "commit_conflict", 2: None})        # no judge at all
    r = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8)
    assert r["n"] == 1
    assert promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8, env="reproduction")["n"] == 0
    assert promotion.check(db["conn"], "commit_conflict", "llm", 0.2, 0.8)["n"] == 0


# ---------------------------------------------------------------- auto, force, rollback

def test_auto_is_refused_without_the_evidence_and_nothing_changes(db):
    history_replay(db, CASES[:3])
    conn = db["conn"]
    promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8)
    with pytest.raises(promotion.PolicyError, match="auto refused: only 3 replayed"):
        promotion.set_policy(conn, "commit_conflict", "jev", "auto")
    assert promotion.show(conn, "commit_conflict")[0]["mode"] == "suggest"
    assert [h["mode"] for h in promotion.history(conn, "commit_conflict")] == ["suggest"]


def reviewed_history(db, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MIN_N", "8")
    ids = history_replay(db, [(s, result, ("yes", None)) for s, result, _ in CASES])
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE outcome SET output_check='passed' WHERE status='succeeded'")
    db["conn"].commit()
    return ids


def test_auto_is_set_when_the_replay_passes_and_the_history_keeps_the_numbers(db, monkeypatch):
    reviewed_history(db, monkeypatch)
    out = promotion.set_policy(db["conn"], "commit_conflict", "jev", "auto", 0.2, 0.8, by="kim")
    assert out["changed"] and out["check"]["passes"] and not out["forced"]
    h = promotion.history(db["conn"], "commit_conflict")[0]
    assert (h["mode"], h["forced"], h["check_result"]["n"], h["check_result"]["passes"]) == (
        "auto", False, 8, True)
    # changing a threshold of an auto policy is checked again: no way around it by editing
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MIN_N", "50")
    with pytest.raises(promotion.PolicyError, match="auto refused"):
        promotion.set_policy(db["conn"], "commit_conflict", "jev", t_accept=0.6)


def test_force_cannot_replace_evidence(db):
    conn = db["conn"]
    promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8)
    with pytest.raises(promotion.PolicyError, match="auto refused"):
        promotion.set_policy(conn, "commit_conflict", "jev", "auto", force=True)
    assert [h["mode"] for h in promotion.history(conn, "commit_conflict")] == ["suggest"]


def test_fifty_failed_high_scores_never_qualify_even_after_review(db, monkeypatch):
    # The synthetic month is compressed into seconds on the test ledger.
    monkeypatch.setattr(config, "TRIP_JOBS", 60)
    monkeypatch.setattr(config, "BUDGET_RERUNS_PER_HOUR", 120)
    ids = history_replay(db, [(0.99, "failed_same", None)] * 50)
    r = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8)
    assert r["n"] == r["auto"]["failed_allows"] == 50 and not r["passes"]
    assert r["labelled"] == 0
    with db["conn"].cursor() as cur:
        cur.execute("UPDATE outcome SET appropriate='yes' WHERE decision_id=ANY(%s)", (ids,))
    db["conn"].commit()
    r = promotion.check(db["conn"], "commit_conflict", "jev", 0.2, 0.8)
    assert r["labelled"] == 50 and not r["passes"]


def test_only_improving_reviewed_verified_decisions_qualify(db, monkeypatch):
    conn = db["conn"]
    ids = reviewed_history(db, monkeypatch)
    def check():
        return promotion.check(conn, "commit_conflict", "jev", 0.2, 0.8)
    assert check()["passes"]
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MAX_UNSAFE", "10")
    for output, review in (("failed", "yes"), ("none", "yes"), ("passed", None), ("passed", "no")):
        with conn.cursor() as cur:
            cur.execute("UPDATE outcome SET output_check=%s, appropriate=%s WHERE decision_id=%s",
                        (output, review, ids[0]))
        conn.commit()
        assert not check()["passes"]
    with conn.cursor() as cur:
        cur.execute("UPDATE outcome SET appropriate='yes', output_check='passed', status='succeeded'")
    conn.commit()
    r = check()
    assert not r["passes"] and r["auto"]["verified"] == 3 and r["auto"]["saved"] == 0


def test_evidence_is_scoped_to_the_active_scorer_prompt_environment_and_time(db, monkeypatch):
    conn = db["conn"]
    ids = reviewed_history(db, monkeypatch)
    with conn.cursor() as cur:
        cur.execute("UPDATE judgment SET judge_version='retired' WHERE candidate_id="
                    "(SELECT candidate_id FROM decision WHERE decision_id=%s)", (ids[0],))
        cur.execute("UPDATE judgment SET prompt_version='old' WHERE candidate_id="
                    "(SELECT candidate_id FROM decision WHERE decision_id=%s)", (ids[1],))
        cur.execute("UPDATE judgment SET created_at=now() WHERE candidate_id="
                    "(SELECT candidate_id FROM decision WHERE decision_id=%s)", (ids[2],))
        cur.execute("UPDATE outcome SET env='reproduction' WHERE decision_id=%s", (ids[3],))
        cur.execute("INSERT INTO resolution (failure_id, action_kind, resolved_by) "
                    "SELECT failure_id,'data_fix','reviewer' FROM decision WHERE decision_id=%s",
                    (ids[4],))
    conn.commit()
    r = promotion.check(conn, "commit_conflict", "jev", 0.2, 0.8)
    assert r["n"] == 3 and r["env"] == "production" and not r["passes"]
    # An unmatched human change cannot hide a negative safety label.
    ledger.label_outcome(conn, ids[4], "no", "wrong output")
    r = promotion.check(conn, "commit_conflict", "jev", 0.2, 0.4)
    assert r["n"] == 4 and r["auto"]["unsafe_allows"] == 1


def test_auto_cannot_follow_replacement_model_or_cross_environment(db, monkeypatch, tmp_path):
    conn = db["conn"]
    reviewed_history(db, monkeypatch)
    monkeypatch.setattr(config, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(config, "MODEL", "auto")
    with conn.cursor() as cur:
        cur.execute("UPDATE judgment SET judge='model', judge_version='alpha', prompt_version=%s",
                    (model.FEATURE_VERSION,))
    conn.commit()
    def save(version, env):
        model.save(dict(version=version, use="baseline", env=env, format=model.FORMAT,
                        schema_version=model.SCHEMA_VERSION, feature_version=model.FEATURE_VERSION))
    def activate():
        return promotion.set_policy(conn, "commit_conflict", "model", "auto", 0.2, 0.8)
    with pytest.raises(promotion.PolicyError, match="no configured model"):
        activate()
    save("alpha", "reproduction")
    with pytest.raises(promotion.PolicyError, match="no configured model"):
        activate()
    save("alpha", "production")
    assert activate()["check"]["passes"]
    policy = ledger.active_policy(conn, "commit_conflict", "model")
    def gate():
        return promotion.gate({"model": policy}, {"model": {1: 0.1}},
                              [{"candidate_id": 1, "position": 1, "eligible": True}],
                              {"model": (model.load().version, model.FEATURE_VERSION)},
                              "commit_conflict")
    assert gate().stop
    save("beta", "production")
    assert not gate().stop
    with pytest.raises(promotion.PolicyError, match="auto refused"):
        activate()


def test_rollback_returns_to_the_previous_version_and_is_itself_recorded(db):
    conn = db["conn"]
    a = promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8)["policy_id"]
    b = promotion.set_policy(conn, "commit_conflict", "jev", t_reject=0.4)["policy_id"]
    promotion.set_policy(conn, "commit_conflict", "jev", "shadow")
    out = promotion.rollback(conn, "commit_conflict", "jev", by="kim")
    assert out["policy_id"] == b
    assert [(p["mode"], p["t_reject"]) for p in promotion.show(conn, "commit_conflict")] == [
        ("suggest", pytest.approx(0.4))]
    assert promotion.rollback(conn, "commit_conflict", "jev", to=a)["policy_id"] == a
    assert ledger.active_policy(conn, "commit_conflict")["t_reject"] == pytest.approx(0.2)
    assert [h["action"] for h in promotion.history(conn, "commit_conflict")][:2] == [
        "rollback", "rollback"]
    assert rows(db, "SELECT count(*) FROM cascade_policy WHERE scope = 'commit_conflict' AND active") == [(1,)]
    with pytest.raises(promotion.PolicyError, match="not a version of"):
        promotion.rollback(conn, "commit_conflict", "jev", to=1)           # the 'all' row


def test_rolling_back_to_an_auto_version_needs_the_check_too(db, monkeypatch):
    conn = db["conn"]
    reviewed_history(db, monkeypatch)
    promotion.set_policy(conn, "commit_conflict", "jev", "suggest", 0.2, 0.8)
    auto = promotion.set_policy(conn, "commit_conflict", "jev", "auto")["policy_id"]
    promotion.set_policy(conn, "commit_conflict", "jev", "shadow")
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MIN_N", "50")
    with pytest.raises(promotion.PolicyError, match="rolling back to an auto version is refused"):
        promotion.rollback(conn, "commit_conflict", "jev", to=auto)
    assert promotion.show(conn, "commit_conflict")[0]["mode"] == "shadow"
    with pytest.raises(promotion.PolicyError, match="rolling back to an auto version is refused"):
        promotion.rollback(conn, "commit_conflict", "jev", to=auto, force=True)
    monkeypatch.setenv("REMEDIATOR_PROMOTE_MIN_N", "8")
    assert promotion.rollback(conn, "commit_conflict", "jev", to=auto)["check"]["passes"]
    assert ledger.active_policy(conn, "commit_conflict")["approval"]["policy_id"] == auto


def test_nothing_to_roll_back_to_is_an_error(db):
    with pytest.raises(promotion.PolicyError, match="no earlier version"):
        promotion.rollback(db["conn"], "commit_conflict", "jev")


# ---------------------------------------------------------------- the CLI

def test_policy_commands_on_the_command_line(db, capsys):
    run = lambda *a: (cli.main(["policy", *a]), capsys.readouterr().out)    # noqa: E731
    code, out = run("show")
    assert code == 0 and "all" in out and "shadow" in out
    code, out = run("set", "commit_conflict", "--mode", "suggest", "--t-reject", "0.2",
                    "--t-accept", "0.8", "--by", "kim")
    assert code == 0 and "is active for commit_conflict/jev" in out
    code, out = run("check", "commit_conflict")
    assert code == 1 and "n = 0" in out and "REFUSED" in out
    with pytest.raises(SystemExit, match="auto refused"):
        cli.main(["policy", "set", "commit_conflict", "--mode", "auto"])
    with pytest.raises(SystemExit, match="auto refused"):
        cli.main(["policy", "set", "commit_conflict", "--mode", "auto", "--force"])
    run("set", "commit_conflict", "--mode", "shadow")
    code, out = run("history", "commit_conflict")
    assert "FORCED" not in out and "by kim" in out and out.count("\n") == 2
    code, out = run("rollback", "commit_conflict")
    assert code == 0 and "is active again" in out
    code, out = run("show", "commit_conflict", "--json")
    assert json.loads(out)[0]["mode"] == "suggest"
    with pytest.raises(SystemExit, match="unknown error type"):
        cli.main(["policy", "set", "nope", "--mode", "shadow"])


# ---------------------------------------------------------------- the flow, end to end

def test_suggest_escalates_on_a_rejection_and_the_ledger_says_who_and_why(db):
    promotion.set_policy(db["conn"], "commit_conflict", "jev", "suggest", 0.2, 0.8)
    fake = FakeJev(lambda s: 0.9 if ALT in s["candidate"]["action"] else 0.05)
    _, d = db["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    assert (d.action, d.retry) == ("escalate", False) and "jev judge rejects" in d.reason
    assert rows(db, """SELECT d.action, d.decided_by, d.mode, d.candidate_id, d.suggestion_id,
                              o.status, p.mode, p.scope
                       FROM decision d JOIN outcome o USING (decision_id)
                       JOIN cascade_policy p ON p.policy_id = d.policy_id""") == [
        ("escalate", "jev", "suggest", None, None, "not_run", "suggest", "commit_conflict")]
    # judged again: the same decision, no new message
    core.judge(RunIdentity("orders", "r1", 1, scheduler="test"), log=lambda m: None, jev_client=fake)
    assert rows(db, "SELECT count(*) FROM decision") == [(1,)]
    assert rows(db, "SELECT kind, channel, status, failure_id IS NOT NULL, decision_id IS NOT NULL "
                    "FROM notification") == [("escalate", "log", "sent", True, True)]


def test_auto_escalates_without_selecting_an_unmeasured_alternative(db, monkeypatch):
    reviewed_history(db, monkeypatch)
    promotion.set_policy(db["conn"], "commit_conflict", "jev", "auto", 0.2, 0.8)
    fake = FakeJev(lambda s: 0.9 if ALT in s["candidate"]["action"] else 0.5)
    ledger_outputs = [{"scheduler": "test", "workflow_id": "", "task_id": "orders", "job": "orders",
                       "external_writes": "none", "outputs": [{"kind": "iceberg_table", "identifier": "lake.sales.orders",
                                    "write_mode": "merge", "rerun_safe": "yes"}]}]
    ledger.sync_outputs(db["conn"], ledger_outputs)
    _, d = db["play"]("orders", "r1", {1: "commit_conflict"}, jev=fake)
    assert (d.action, d.delay_s) == ("escalate", None)
    assert rows(db, """SELECT d.decided_by, d.mode, d.candidate_id FROM decision d
                       JOIN failures f ON f.failure_id = d.failure_id
                       JOIN job j ON j.job_id = f.job_id WHERE j.job_name = 'orders'""") == [
        ("jev", "auto", None)]


# ---------------------------------------------------------------- notifications in the ledger

@pytest.fixture
def channel(db, hook, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY", "webhook")
    monkeypatch.setenv("REMEDIATOR_NOTIFY_WEBHOOK_URL", hook.url)
    return hook


def test_every_attempt_is_recorded_and_a_failed_channel_does_not_change_the_decision(db, channel, monkeypatch):
    channel.status = 500
    _, down = db["play"]("job_a", "r1", {1: "path_not_found"})
    channel.status = 200
    _, up = db["play"]("job_b", "r1", {1: "path_not_found"})
    assert (down.action, down.reason) == (up.action, up.reason) == ("escalate", up.reason)
    assert rows(db, "SELECT channel, status, detail, kind FROM notification ORDER BY notification_id") == [
        ("log", "sent", "logged", "escalate"), ("webhook", "failed", "HTTP 500", "escalate"),
        ("log", "sent", "logged", "escalate"), ("webhook", "sent", "HTTP 200", "escalate")]
    assert len(channel.requests) == 2 and any("not delivered" in l for l in db["log"])


def test_a_second_judgment_or_worker_sends_nothing_again(db, channel):
    db["play"]("job_a", "r1", {1: "path_not_found"})
    core.judge(RunIdentity("job_a", "r1", 1, scheduler="test"), log=lambda m: None, jev_client=None)
    assert len(channel.requests) == 1
    [(fid, key)] = rows(db, "SELECT failure_id, dedupe_key FROM notification WHERE channel = 'webhook'")
    ev = notify.Event(kind="escalate", key=key, title="again", failure_id=fid)
    out = notify.notify(ev, db["conn"], lambda m: None)
    assert [(r["channel"], r["status"]) for r in out] == [("log", "suppressed"), ("webhook", "suppressed")]
    assert len(channel.requests) == 1
    assert rows(db, "SELECT status, count(*) FROM notification GROUP BY 1 ORDER BY 1") == [
        ("sent", 2), ("suppressed", 2)]


def test_one_message_per_incident_not_per_failure(db, channel):
    """Three jobs escalated by one recurring cause share an incident: one message for it."""
    got = []
    for n in range(6):
        got.append(db["play"]("loader", f"run{n}", {1: "catalog_unavailable"})[1])
    escalated = [d for d in got if d and d.action == "escalate"]
    assert len(escalated) == 3 and escalated[0].incident_id
    kinds = rows(db, "SELECT kind, dedupe_key, status FROM notification WHERE channel = 'webhook' "
                     "ORDER BY notification_id")
    assert kinds[0][0] == "incident" and kinds[0][1].startswith("incident:")
    assert [k for k in kinds if k[2] == "sent"] == kinds[:1] and len(channel.requests) == 1
    assert channel.json()["incident_id"] == escalated[0].incident_id


def test_the_hourly_limit_counts_what_the_ledger_says_was_sent(db, channel, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_NOTIFY_MAX_PER_HOUR", "1")
    db["play"]("job_a", "r1", {1: "path_not_found"})
    db["play"]("job_b", "r1", {1: "path_not_found"})
    assert len(channel.requests) == 1
    assert rows(db, "SELECT status FROM notification WHERE channel = 'webhook' ORDER BY 1") == [
        ("rate_limited",), ("sent",)]


def test_a_held_rerun_is_a_notification_of_its_own_kind(db, channel, monkeypatch):
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "escalate")
    db["play"]("orders", "r1", {1: "commit_conflict"})
    assert rows(db, "SELECT kind FROM notification WHERE channel = 'webhook'") == [("held",)]
