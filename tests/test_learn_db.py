"""The new-error inbox, resolutions, promotion and the training export. Needs a Postgres."""
import json

import pytest

from remediator import cli, learn, ledger
from remediator.graph import exceptions
from tests.graph_evidence import _at
from tests.postgres import DSN, MIGRATIONS, fail, q, run_of, run_sql

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")

SECRET_TEXT = ("WeirdStoreError: write to s3://bucket/part-00017 failed for user kim@example.org "
               "password=hunter2 at 10.2.3.4 (request 8f14e45f-ceea-467a-9575-1c8b3cf7a1d2)")


def failure(db, app, cls="WeirdStoreError", text=SECRET_TEXT, code="unknown"):
    return db["q"](f"""INSERT INTO failures (app_name, unit_uid, error_code, error_class, error_text)
                       VALUES ('{app}', 'uid-{app}', '{code}', '{cls}', $t${text}$t$) RETURNING failure_id""")[0][0]


def test_the_normalised_template_hides_the_variable_and_the_secret_parts():
    ident = learn.normalise("x.y.WeirdStoreError", SECRET_TEXT)
    assert ident.startswith("WeirdStoreError: ")
    for gone in ("hunter2", "kim@example.org", "10.2.3.4", "8f14e45f", "00017"):
        assert gone not in ident
    a = learn.normalise("E", "block 12 failed on host-7 after 31 s")
    b = learn.normalise("E", "block 99 failed on host-7 after 5 s")
    assert a == b


def test_an_unexplained_failure_enters_the_inbox_once_and_counts_each_failure(db):
    f1, f2 = failure(db, "a1"), failure(db, "a2")
    for f in (f1, f1, f2):
        learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    rows = learn.new_errors(db["conn"])
    assert len(rows) == 1 and rows[0]["count"] == 2
    assert sorted(rows[0]["example_failure_ids"]) == sorted([f1, f2])
    stored = db["q"]("SELECT identifier, example_text FROM exception_ref WHERE status = 'candidate'")
    assert all("hunter2" not in c and "kim@example.org" not in c for c in stored[0])


def test_a_failure_with_a_catalogued_exception_or_no_text_is_not_new(db):
    exceptions.load(db["conn"], [{"project": "iceberg-java", "id": "CommitFailedException",
                                  "our_type": "commit_conflict", "rerun": "as_is",
                                  "provenance": "codex-reviewed", "confidence": "high",
                                  "review": "agreed", "evidence_url": ""}])
    f = failure(db, "known", cls="CommitFailedException", text="boom")
    db["q"](f"INSERT INTO failure_exception SELECT {f}, exception_id, now() FROM exception_ref "
            f"WHERE identifier = 'CommitFailedException' RETURNING 1")
    assert learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z") is None
    empty = failure(db, "empty", cls="", text="")
    assert learn.record_new(db["conn"], empty, "2026-01-01T00:00:00Z") is None


def test_resolve_records_the_action_and_redacts_the_note(db):
    f = failure(db, "r1")
    learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    rid = learn.resolve(db["conn"], f, "config_change", note="used password=hunter2 in the retry",
                        link="https://example.org/pr/1", by="kim", key="spark.x", old="2g", new="4g")
    row = db["q"](f"SELECT action_kind, config_key, old_value, new_value, note, resolved_by, "
                  f"exception_id FROM resolution WHERE resolution_id = {rid}")[0]
    assert row[:4] == ("config_change", "spark.x", "2g", "4g") and "hunter2" not in row[4]
    assert row[6] is not None
    with pytest.raises(ValueError):
        learn.resolve(db["conn"], f, "config_change")
    with pytest.raises(ValueError):
        learn.resolve(db["conn"], f, "magic")
    with pytest.raises(ValueError):
        learn.resolve(db["conn"], 999999, "ignore")


def test_promote_makes_a_pending_catalog_entry_and_never_a_rerun(db):
    f1, f2 = failure(db, "p1"), failure(db, "p2", cls="OtherError", text="strange thing 5")
    for f in (f1, f2):
        learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    learn.resolve(db["conn"], f1, "config_change", key="spark.x", old="2g", new="4g",
                  link="https://github.com/o/r/issues/1", by="kim")
    learn.resolve(db["conn"], f2, "rerun_as_is", by="kim")
    done = learn.promote(db["conn"])
    assert {d["action"] for d in done} == {"adjust", "escalate"}
    rows = db["q"]("""SELECT r.project, r.provenance, r.approval, r.status, f.action, f.retryable,
                             f.provenance, f.direction
                      FROM exception_ref r JOIN exception_fix f USING (exception_id)
                      WHERE r.status = 'promoted' ORDER BY f.action""")
    assert rows[0] == ("learned", "learned-from-resolution", "pending", "promoted", "adjust",
                       "depends", "learned-from-resolution", "up")
    assert rows[1][4:6] == ("escalate", "no")                 # 'rerun as it was' is not a fix
    assert db["q"]("SELECT count(*) FROM exception_evidence WHERE kind = 'github'")[0][0] == 1
    assert learn.new_errors(db["conn"]) == []
    eid = done[0]["exception_id"]
    assert learn.approve(db["conn"], eid) is True
    assert db["q"](f"SELECT approval FROM exception_ref WHERE exception_id = {eid}")[0][0] == "approved"
    # coverage does not count the inbox
    assert all(c["project"] != learn.CANDIDATE_PROJECT for c in exceptions.coverage(db["conn"]))


def test_the_training_export_has_only_allow_listed_redacted_fields(db):
    f = failure(db, "t1")
    learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    learn.resolve(db["conn"], f, "code_fix", note="mail kim@example.org", link="https://e.org/1", by="kim")
    rec = learn.export_training(db["conn"])
    assert len(rec) == 1
    assert set(rec[0]) == {"resolution_id", "context", "exception", "candidate_fixes",
                           "chosen_fix", "outcome"}
    text = learn.to_jsonl(rec)
    for secret in ("hunter2", "kim@example.org", "10.2.3.4"):
        assert secret not in text
    assert json.loads(text)["chosen_fix"]["action"] == "code_fix"
    assert "app_name" not in text and "t1" not in json.dumps(rec[0]["context"])


def test_the_cli_commands(db, capsys, tmp_path):
    f = failure(db, "c1")
    learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    assert cli.main(["errors", "new"]) == 0
    assert "WeirdStoreError" in capsys.readouterr().out
    assert cli.main(["resolve", str(f), "--action", "infra_fix", "--note", "restarted",
                     "--by", "kim"]) == 0
    assert cli.main(["errors", "promote"]) == 0
    assert "approval pending" in capsys.readouterr().out
    out = tmp_path / "t.jsonl"
    assert cli.main(["export", "training", "--out", str(out)]) == 0
    assert len(out.read_text().splitlines()) == 1


def test_the_next_run_is_filled_in_when_the_job_ran_again(db):
    f = failure(db, "n1")
    learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    rid = learn.resolve(db["conn"], f, "ignore", by="kim")
    assert db["q"](f"SELECT next_run_succeeded FROM resolution WHERE resolution_id = {rid}")[0][0] is None
    assert learn.observe_next(db["conn"]) == 0            # no attempts to look at


def test_the_resolution_is_a_node_in_the_generic_views(db):
    f = failure(db, "v1")
    learn.record_new(db["conn"], f, "2026-01-01T00:00:00Z")
    learn.resolve(db["conn"], f, "data_fix", by="kim")
    assert db["q"]("SELECT count(*) FROM graph_node WHERE node_type = 'Resolution'")[0][0] == 1
    assert db["q"]("SELECT count(*) FROM graph_edge WHERE rel IN ('resolved_by', 'about')")[0][0] == 2


def test_the_judgment_puts_an_uncatalogued_failure_in_the_inbox_and_not_a_catalogued_one(db):
    _, d = db["play"]("writer", "r1", {1: "commit_conflict"}, failed_at=_at(3))   # nothing loaded
    rows = learn.new_errors(db["conn"])
    assert len(rows) == 1 and d.failure_id in rows[0]["example_failure_ids"]
    exceptions.load_all(db["conn"])
    _, d2 = db["play"]("writer", "r2", {1: "commit_conflict"}, failed_at=_at(2))
    assert d2.failure_id not in [x for r in learn.new_errors(db["conn"]) for x in r["example_failure_ids"]]


def _failed(conn, evidence, settings=None):
    run = run_of("orders", "day-1")
    ids = ledger.ensure_run(conn, run)
    ledger.begin_attempt(conn, ids, run, settings or {})
    ledger.finish_attempt(conn, ids, run, None, "FAILED")
    return fail(conn, evidence, run)[0]


def _retry(conn, *, number=2, day="day-1", generation=0, state="COMPLETED", settings=None):
    run = run_of("orders", day, number, generation=generation)
    ids = ledger.ensure_run(conn, run)
    ledger.begin_attempt(conn, ids, run, settings or {})
    if state:
        ledger.finish_attempt(conn, ids, run, None, state)
    return q(conn, """SELECT attempt_id FROM attempt WHERE job_run_id = %s
                      AND try_number = %s AND generation = %s""",
             ids.job_run_id, number, generation)[0][0]


def test_resolution_follows_first_retry_even_when_later_attempts_succeed(conn, evidence):
    fid = _failed(conn, evidence)
    rid = learn.resolve(conn, fid, "rerun_as_is")
    other = _retry(conn, day="day-2")
    _retry(conn, generation=1)
    _retry(conn, number=3)
    assert learn.export_training(conn)[0]["outcome"]["next_run_succeeded"] is None
    retry = _retry(conn, state=None)
    assert learn.export_training(conn)[0]["outcome"]["next_run_succeeded"] is None
    with pytest.raises(ValueError):
        learn.confirm(conn, rid, other, verified=True, reviewed_by="tester")
    _retry(conn, state="FAILED")
    assert q(conn, "SELECT observed_attempt_id, next_run_succeeded FROM resolution") == [
        (retry, False)]
    _retry(conn, number=4)
    assert learn.observe_next(conn) == 0
    assert learn.export_training(conn)[0]["outcome"]["next_run_succeeded"] is False
    with pytest.raises(ValueError):
        learn.confirm(conn, rid, retry, verified=True, reviewed_by="tester")
    learn.confirm(conn, rid, retry, verified=False, reviewed_by="tester")
    assert q(conn, "SELECT verified FROM resolution_feedback") == [(False,)]


def test_preexisting_retry_is_not_credit_for_a_new_fix(conn, evidence):
    fid = _failed(conn, evidence)
    _retry(conn, state=None)
    learn.resolve(conn, fid, "code_fix")
    _retry(conn)
    _retry(conn, number=3)
    assert learn.export_training(conn)[0]["outcome"]["next_run_succeeded"] is None


def test_upgrade_clears_a_legacy_success_from_another_job_run(base, evidence):
    migration = "29-ops-migrate-resolution.sql"
    run_sql(base, *(f for f in MIGRATIONS if f < migration), "02-ops-seed.sql")
    fid = _failed(base, evidence)
    rid = learn.resolve(base, fid, "rerun_as_is")
    _retry(base, day="day-2")
    q(base, "UPDATE resolution SET next_run_succeeded = true RETURNING 1")
    run_sql(base, migration)
    assert q(base, "SELECT next_run_succeeded FROM resolution") == [(None,)]
    retry = _retry(base)
    learn.confirm(base, rid, retry, verified=True, reviewed_by="tester")
    run_sql(base, migration)
    assert q(base, "SELECT observed_attempt_id, verified FROM resolution_feedback") == [
        (retry, True)]


def test_matching_config_needs_an_explicit_idempotent_review(conn, evidence):
    fid = _failed(conn, evidence, {"executor.memory": "2g"})
    rid = learn.resolve(conn, fid, "config_change", key="executor.memory", old="2g", new="4g")
    retry = _retry(conn, settings={"executor.memory": "4g"})
    assert q(conn, "SELECT next_run_succeeded, verified FROM resolution") == [(True, None)]
    assert q(conn, "SELECT count(*) FROM resolution_feedback") == [(0,)]
    learn.confirm(conn, rid, retry, verified=True, reviewed_by="reviewer")
    first = q(conn, "SELECT reviewed_at FROM resolution_feedback")[0][0]
    learn.confirm(conn, rid, retry, verified=True, reviewed_by="reviewer")
    assert q(conn, "SELECT reviewed_at FROM resolution_feedback") == [(first,)]
    with pytest.raises(ValueError):
        learn.confirm(conn, rid, retry, verified=False, reviewed_by="reviewer")
    exported = learn.export_training(conn)
    assert exported[0]["outcome"]["verified"] is True
    assert "reviewer" not in learn.to_jsonl(exported)
    q(conn, """UPDATE attempt SET verification = '{"result":"incomplete"}'
               WHERE attempt_id = %s RETURNING 1""", retry)
    assert q(conn, "SELECT next_run_succeeded, verified FROM resolution") == [(False, None)]
    assert q(conn, "SELECT count(*) FROM resolution_feedback") == [(0,)]
    with pytest.raises(ValueError):
        learn.confirm(conn, rid, retry, verified=True, reviewed_by="reviewer")


@pytest.mark.parametrize("action, old, new, applied", [
    ("config_change", "1g", "4g", {"x": "4g"}),
    ("config_change", "2g", "4g", {"x": "8g"}),
    ("config_change", "2g", "2g", {"x": "2g"}),
    ("config_change", "2g", "", {}),
    ("config_change", "2g", "4g", {"x": "4g", "y": "4"}),
    ("rerun_as_is", "", "", {}),
    ("ignore", "", "", {"x": "2g"}),
])
def test_unmatched_actions_do_not_teach_even_a_negative(conn, evidence, action, old, new, applied):
    fid = _failed(conn, evidence, {"x": "2g"})
    rid = learn.resolve(conn, fid, action, key="x", old=old, new=new)
    retry = _retry(conn, settings=applied)
    for verified in (True, False):
        with pytest.raises(ValueError):
            learn.confirm(conn, rid, retry, verified=verified, reviewed_by="tester")
    assert q(conn, "SELECT count(*) FROM resolution_feedback") == [(0,)]


def test_ambiguous_resolution_withdraws_credit(conn, evidence):
    fid = _failed(conn, evidence)
    rid = learn.resolve(conn, fid, "data_fix")
    retry = _retry(conn)
    with pytest.raises(ValueError):
        learn.confirm(conn, rid, retry, verified=True, reviewed_by=" ")
    learn.confirm(conn, rid, retry, verified=True, reviewed_by="tester")
    assert q(conn, "SELECT action_kind FROM resolution_feedback") == [("data_fix",)]
    learn.resolve(conn, fid, "code_fix")
    assert q(conn, "SELECT count(*) FROM resolution_feedback") == [(0,)]
    assert learn.export_training(conn)[0]["outcome"]["verified"] is None


def test_conflicting_changes_require_review_and_recurring_templates_keep_approval(db):
    conn = db["conn"]
    for app, old, new in (("a", "2g", "4g"), ("b", "4g", "2g")):
        fid = failure(db, app)
        eid = learn.record_new(conn, fid, _at(3))
        learn.resolve(conn, fid, "config_change", key="executor.memory", old=old, new=new)
    [proposal] = learn.promote(conn)
    assert (proposal["action"], proposal["confidence"]) == ("escalate", "low")
    again = failure(db, "again")
    assert learn.record_new(conn, again, _at(2)) == eid
    assert exceptions.fixes_for(conn, failure_id=again) == []
    assert learn.approve(conn, eid)
    assert exceptions.fixes_for(conn, failure_id=again)[0]["exception_id"] == eid
    assert learn.approve(conn, eid, reject=True)
    assert exceptions.fixes_for(conn, failure_id=again) == []
    assert exceptions.fixes_for(conn, exception=proposal["identifier"]) == []
    assert learn.new_errors(conn) == [] and learn.promote(conn) == []


def test_confirmation_cli_marks_a_checked_business_failure(db, evidence):
    conn = db["conn"]
    fid = _failed(conn, evidence)
    rid = learn.resolve(conn, fid, "rerun_as_is")
    retry = _retry(conn)
    assert cli.main(["confirm-resolution", str(rid), "--attempt", str(retry),
                     "--verified", "no", "--by", "checker"]) == 0
    result = learn.export_training(conn)[0]["outcome"]
    assert result["next_run_succeeded"] is True and result["verified"] is False
