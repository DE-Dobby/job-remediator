"""The classifier's SQL against a real Postgres: migration 13, the judgment rows the
model stores, what training reads back, and a person's label. Skipped unless
REMEDIATOR_TEST_DSN is set (see test_ledger_db.py)."""
import pytest

from remediator import cli, learn, ledger, model
from tests.postgres import DSN, SQL, T0, decide, fail, q, run_of

pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")
CAND = {"candidate_key": "retry|||", "kind": "retry", "rule_id": 18,
        "rule_snapshot": {"action": "retry"}, "position": 1, "eligible": True}
FEAT = {"version": model.FEATURE_VERSION, "cat": {"error_code": "commit_conflict"},
        "num": {"attempt": 1}, "signals": []}


def judged(conn, evidence, job, status="succeeded", features=FEAT, judge="model"):
    """A decided failure whose chosen candidate was judged, with its final outcome."""
    fid, ids, cls, sug = fail(conn, evidence, run_of(job, "r1"), "commit_conflict")
    [c] = ledger.store_candidates(conn, fid, [CAND])
    if judge:
        ledger.store_judgment(conn, c["candidate_id"], {
            "judge": judge, "judge_version": "v1", "prompt_version": model.FEATURE_VERSION,
            "score": 0.7 if judge == "jev" else None,
            "status": "ok" if judge == "jev" else "no_model", "context": {},
            "context_as_of": T0, "features": features})
    d, _ = decide(conn, fid, cls, sug, candidate_id=c["candidate_id"])
    with conn.cursor() as cur:
        cur.execute("UPDATE outcome SET status = %s, output_check = 'passed', "
                    "observed_at = now(), env = 'production' WHERE decision_id = %s",
                    (status, d["decision_id"]))
    conn.commit()
    return d["decision_id"], fid


def test_the_migration_runs_twice_and_adds_the_column_and_the_table(conn):
    with conn.cursor() as cur:
        cur.execute((SQL / "13-ops-migrate-model.sql").read_text())
    conn.commit()
    assert q(conn, "SELECT count(*) FROM information_schema.columns WHERE "
                   "table_name = 'judgment' AND column_name = 'features' "
                   "AND table_schema = current_schema()") == [(1,)]
    assert q(conn, "SELECT count(*) FROM model_version") == [(0,)]


def test_a_model_judgment_stores_its_features_and_no_model_status(conn, evidence):
    judged(conn, evidence, "orders")
    assert q(conn, "SELECT judge, status, score, features->>'version', features->'cat' "
                   "FROM judgment") == [("model", "no_model", None, "1",
                                         {"error_code": "commit_conflict"})]


def test_training_reads_decided_candidates_with_a_final_result_and_features(conn, evidence):
    a, fa = judged(conn, evidence, "orders", "succeeded")
    judged(conn, evidence, "events", "failed_same")
    judged(conn, evidence, "pending_job", "pending")              # no result yet
    judged(conn, evidence, "no_features", "succeeded", judge=None)  # model was off
    judged(conn, evidence, "jev_only", "succeeded", judge="jev")    # no features of a model
    rows = ledger.model_rows(conn)
    assert sorted((r["status"], r["env"]) for r in rows) == [
        ("failed_same", "production"), ("succeeded", "production")]
    assert rows[0]["features"] == FEAT and rows[0]["job_id"] and rows[0]["job_run_id"]
    assert {r["failure_id"] for r in rows} >= {fa}
    assert ledger.model_rows(conn, T0) == []                       # nothing observed by then
    data = model.dataset(rows)
    assert sorted(r["label"] for r in data) == [0, 1]


def test_a_person_labels_an_outcome(conn, evidence):
    d, _ = judged(conn, evidence, "orders")
    assert ledger.label_outcome(conn, d, "no", "wrote twice")
    assert q(conn, "SELECT appropriate, safety_violation FROM outcome") == [("no", "wrote twice")]
    assert ledger.label_outcome(conn, d, "yes", None)              # the other field stays
    assert q(conn, "SELECT appropriate, safety_violation FROM outcome") == [("yes", "wrote twice")]
    assert ledger.label_outcome(conn, d, None, "")                 # '' clears it
    assert q(conn, "SELECT safety_violation FROM outcome") == [(None,)]
    assert not ledger.label_outcome(conn, d + 99, "yes", None)


def test_a_trained_model_is_recorded_once(conn):
    v = {"version": "abc123", "use": "baseline", "feature_version": "1", "schema_version": 13,
         "cut": None, "rows": 40, "evaluation": {"chosen": "baseline"}}
    ledger.record_model_version(conn, v)
    ledger.record_model_version(conn, {**v, "rows": 41})
    assert q(conn, "SELECT version, kind, rows, evaluation->>'chosen' FROM model_version") == [
        ("abc123", "baseline", 40, "baseline")]


def _reviewed_retry(conn, evidence, run_key, *, action="rerun_as_is", escalate=False,
                    exception_id=None, reviewed=None):
    job = "orders"
    run = run_of(job, run_key)
    ids = ledger.ensure_run(conn, run)
    ledger.begin_attempt(conn, ids, run, {})
    fid, _, cls, sug = fail(conn, evidence, run, "commit_conflict")
    if exception_id:
        q(conn, "INSERT INTO failure_exception VALUES (%s, %s, now()) RETURNING 1",
          fid, exception_id)
    [c] = ledger.store_candidates(conn, fid, [CAND])
    ledger.store_judgment(conn, c["candidate_id"], {
        "judge": "model", "judge_version": "none", "prompt_version": model.FEATURE_VERSION,
        "status": "no_model", "score": None, "context": {}, "context_as_of": T0,
        "features": FEAT})
    d, _ = decide(conn, fid, cls, sug, action="escalate" if escalate else "retry",
                  candidate_id=None if escalate else c["candidate_id"])
    rid = learn.resolve(conn, fid, action, by="operator")
    retry = run_of(job, run_key, 2)
    ledger.begin_attempt(conn, ids, retry, {})
    ledger.finish_attempt(conn, ids, retry, None, "COMPLETED", settings={})
    aid = q(conn, "SELECT attempt_id FROM attempt WHERE job_run_id=%s AND try_number=2",
            ids.job_run_id)[0][0]
    if reviewed is not None:
        learn.confirm(conn, rid, aid, verified=reviewed, reviewed_by="peer")
    return d["decision_id"], rid, aid


def test_reviewed_retry_enters_training_only_after_same_input_check(db, evidence):
    conn = db["conn"]
    did, rid, aid = _reviewed_retry(conn, evidence, "r1")
    assert q(conn, "SELECT output_check FROM outcome") == [("none",)]
    cut = ledger.now(conn)
    assert not model.dataset(ledger.model_rows(conn))
    assert cli.main(["confirm-resolution", str(rid), "--attempt", str(aid),
                     "--verified", "yes", "--by", "reviewer"]) == 0
    assert not model.dataset(ledger.model_rows(conn, cut))
    [r] = model.dataset(ledger.model_rows(conn))
    assert r["label"] == 1 and r["verified"] is True
    def counts():
        return ledger.precedents(conn, r["job_id"], None, r["error_code"], CAND,
                                  ledger.now(conn), verified_only=True)["job_action"]
    assert counts()["succeeded"] == 1
    cut = ledger.now(conn)
    assert ledger.label_outcome(conn, did, "no", "duplicate write")
    assert not ledger.model_rows(conn, cut)
    assert model.dataset(ledger.model_rows(conn))[0]["label"] == 0
    assert counts()["succeeded"] == 0 and counts()["failed_other"] == 1


def test_a_different_action_never_gets_credit_and_a_vetoed_retry_can_be_reviewed(conn, evidence):
    _reviewed_retry(conn, evidence, "r1", action="data_fix", reviewed=True)
    _reviewed_retry(conn, evidence, "r2", escalate=True, reviewed=True)
    _reviewed_retry(conn, evidence, "r3", reviewed=False)
    assert [r["label"] for r in model.dataset(ledger.model_rows(conn))] == [1, 0]


def test_independent_manual_repairs_are_advice_only_and_disagreements_abstain(conn, evidence):
    eid = q(conn, """INSERT INTO exception_ref
        (project,version,identifier,rerun,provenance,confidence) VALUES
        ('local','1','Timeout','no','codex-reviewed','high') RETURNING exception_id""")[0][0]
    def add(key, action="data_fix"):
        _reviewed_retry(conn, evidence, key, action=action, escalate=True,
                        exception_id=eid, reviewed=True)
    add("one")
    fid, *_ = fail(conn, evidence, run_of("orders", "today"), "commit_conflict")
    q(conn, "INSERT INTO failure_exception VALUES (%s, %s, now()) RETURNING 1", fid, eid)
    cut = ledger.now(conn)
    add("two")
    assert not ledger.reviewed_fix(conn, fid, cut, "reproduction")
    assert not ledger.reviewed_fix(conn, fid, ledger.now(conn), "production")
    note = ledger.reviewed_fix(conn, fid, ledger.now(conn), "reproduction")
    assert "data_fix on 2 prior runs" in note and "peer" not in note
    add("three", "code_fix")
    assert not ledger.reviewed_fix(conn, fid, ledger.now(conn), "reproduction")
    assert not ledger.model_rows(conn)
