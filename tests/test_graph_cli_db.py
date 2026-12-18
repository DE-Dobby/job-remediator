"""`remediator graph ...` and the demo, against a real Postgres (see test_ledger_db.py)."""
import json
import os
import pathlib

import pytest

from remediator import cli, jev
from remediator.graph import demo, export
from tests.conftest import FakeJev
from tests.test_flow_db import DSN, db  # noqa: F401  (the fixture)
from tests.test_graph_db import _at, shaped, table

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
pytestmark = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")


def test_the_bundled_scenario_evidence_is_the_public_fixtures():
    for name, ev in demo.load_evidence().items():
        assert ev == json.loads((FIXTURES / f"{name}.json").read_text()), name


def _ask(capsys, *argv):
    assert cli.main(["graph", "ask", *argv]) == 0
    return capsys.readouterr().out


def test_ask_answers_each_question_for_a_stored_failure(db, capsys):
    for job, ago in (("writer_a", 6), ("writer_b", 3)):
        d = db["play"](job, "r1", {1: "commit_conflict"}, failed_at=_at(ago),
                       mutate=shaped(writes=[table("orders")]))[1]
    fid = str(d.failure_id)
    assert "1 other writer(s) of a table it writes lost a commit" in _ask(capsys, "q1", "--failure", fid)
    assert "writer_a" in _ask(capsys, "q1", "--failure", fid)
    assert "incident 1 (commit_conflict, 2 failures)" in _ask(capsys, "q5", "--failure", fid)
    out = _ask(capsys, "all", "--failure", fid)
    assert [line[:2] for line in out.splitlines()] == ["Q1", "Q2", "Q3", "Q4", "Q5", "Q6"]
    got = json.loads(_ask(capsys, "q1", "--failure", fid, "--json"))
    assert got["q1"]["writers"] == 1


def test_ask_as_of_an_earlier_time_knows_less(db, capsys):
    for job, ago in (("writer_a", 6), ("writer_b", 3)):
        d = db["play"](job, "r1", {1: "commit_conflict"}, failed_at=_at(ago),
                       mutate=shaped(writes=[table("orders")]))[1]
    out = _ask(capsys, "q1", "--failure", str(d.failure_id), "--as-of", "2026-01-01T00:00:00Z")
    assert "no other writer of its tables lost a commit just before" in out


def test_ask_about_a_failure_that_does_not_exist_says_so(db):
    with pytest.raises(SystemExit, match="no failure 999"):
        cli.main(["graph", "ask", "q1", "--failure", "999"])


def test_export_gives_mermaid_and_html_of_the_same_graph(db, capsys, tmp_path):
    for job, ago in (("writer_a", 6), ("writer_b", 3)):
        db["play"](job, "r1", {1: "commit_conflict"}, failed_at=_at(ago),
                   mutate=shaped(writes=[table("orders")], node="worker-1"))
    assert cli.main(["graph", "export", "--format", "mermaid"]) == 0
    mermaid = capsys.readouterr().out
    assert mermaid.startswith("flowchart LR")
    for needle in ("lake.sales.orders", "-->|writes|", "-->|member_of|", "-->|failed|",
                   "k8s_node: worker-1", "classDef failure"):
        assert needle in mermaid, needle
    out = tmp_path / "g.html"
    assert cli.main(["graph", "export", "--format", "html", "--out", str(out)]) == 0
    page = out.read_text()
    assert page.startswith("<!doctype html>") and "lake.sales.orders" in page
    for external in ("<script src", "<link", "@import", "https://", "<img", "<iframe"):
        assert external not in page, external      # nothing is fetched when it is opened
    full = export.collect(db["conn"], "full")
    assert {n["type"] for n in full["nodes"]} >= {"Run", "Attempt", "Signal", "Candidate"}
    near = export.collect(db["conn"], "summary", failure=1, depth=1)
    assert len(near["nodes"]) < len(export.collect(db["conn"])["nodes"])


def test_the_demo_runs_offline_without_a_key_and_answers_every_question(monkeypatch, tmp_path,
                                                                        capsys):
    monkeypatch.delenv("JEV_API_KEY", raising=False)
    assert cli.main(["graph", "demo", "--dsn", DSN, "--out-dir", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "No JEV_API_KEY in the environment" in out
    for line in ("Q1 same-table conflicts (writer_c)\n      2 other writer(s)",
                 "feeder (dataset): failed", "3 other job(s) failing the same way",
                 "neighbours retry_after: 1 ok, 1 failed", "incident 2 (commit_conflict, 3 failures)",
                 "agg_daily→adjust/succeeded"):
        assert line in out, line
    assert "the upstream job feeder failed" in out and "escalate" in out
    assert {p.name for p in tmp_path.iterdir()} == {"graph.mmd", "graph.html", "answers.json"}
    # the scratch schema is gone
    import psycopg2
    with psycopg2.connect(DSN) as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM information_schema.schemata "
                    "WHERE schema_name LIKE 'graph_demo_%'")
        assert cur.fetchone()[0] == 0


def test_the_demo_with_a_fake_jev_stores_scores_and_leaks_neither_names_nor_a_key(
        monkeypatch, tmp_path, capsys):
    fake = FakeJev(lambda state: 0.8 if state["candidate"]["kind"] == "adjust" else 0.4)
    monkeypatch.setattr(jev, "from_env", lambda: fake)
    monkeypatch.setenv("JEV_API_KEY", "key-that-must-not-appear-1234567890")
    result = demo.run(DSN, tmp_path, quiet=True)
    out = capsys.readouterr().out
    assert result["jev"]["calls"] == len(fake.states) > 0
    assert result["jev"]["by_status"] == {"ok": result["jev"]["calls"]}
    assert "Jev (live, shadow)" in out
    sent = json.dumps(fake.states)
    for name in ("writer_a", "lake.sales", "catalog.example", "objects.example", "worker-1",
                 "feeder", "agg_daily", "scheduled__"):
        assert name not in sent, name
    assert all("graph" in s for s in fake.states)
    for f in tmp_path.iterdir():
        assert "key-that-must-not-appear" not in f.read_text()
    assert "key-that-must-not-appear" not in out
    # the rule decided: Jev's scores changed no action
    by_job = {(d["job"], d["attempt"]): d["action"] for d in result["decisions"]}
    assert by_job[("writer_c", 1)] == "retry_after" and by_job[("consumer", 1)] == "escalate"
    assert os.environ["JEV_API_KEY"]


def test_compare_scores_every_state_again_without_the_graph_facts(monkeypatch, capsys):
    fake = FakeJev(lambda state: 0.7 if "graph" in state else 0.5)
    monkeypatch.setattr(jev, "from_env", lambda: fake)
    result = demo.run(DSN, compare=True, quiet=True)
    n = result["jev"]["calls"]
    assert len(fake.states) == 2 * n and result["jev"]["compared"] == n
    assert sum("graph" in s for s in fake.states) == n
    assert result["jev"]["mean_abs_change"] == 0.2
    assert "without the graph facts" in capsys.readouterr().out
    assert all("context" not in j for d in result["decisions"] for j in d["jev"])


class _FakeLlmClient(FakeJev):
    """Stands in for llm_judge.LlmClient: scores higher when the state has graph facts."""

    def __init__(self, model, url=None, mode="logprob"):
        super().__init__(lambda s: 0.3 if "graph" in s else 0.2)
        self.model, self.mode, self.timeout_s = model, mode, 5


def test_the_demo_puts_local_models_next_to_jev_with_and_without_the_graph(
        monkeypatch, tmp_path, capsys):
    from remediator import llm_judge
    jev_fake = FakeJev(0.6)
    monkeypatch.setattr(jev, "from_env", lambda: jev_fake)
    clients = {}

    def make(model, url=None, mode="logprob"):
        clients[model] = _FakeLlmClient(model, url, mode)
        return clients[model]
    monkeypatch.setattr(llm_judge, "LlmClient", make)
    result = demo.run(DSN, tmp_path, quiet=True, llm_models=("m-big", "m-small"))
    rows = result["compare"]
    assert rows and all(set(r["llm"]) == {"m-big", "m-small"} for r in rows)
    assert all(r["llm"][m]["score"] == 0.3 and r["llm"][m]["without_graph"] == 0.2
               for r in rows for m in r["llm"])
    # every judge saw the states Jev saw (the first model through core.judge, the second
    # afterwards from the stored contexts), and only those
    assert any("graph" in s for s in clients["m-small"].states)
    assert all(r["jev"]["score"] == 0.6 for r in rows)
    assert {r["label"][1] for r in rows if r["label"][0]} <= {"observed", "assumed"}
    assert result["judges"]["m-big"]["answered"] == len(rows)
    html = (tmp_path / "graph.html").read_text()
    assert "Judges side by side" in html and "m-big (ms)" in html
    assert "llm" in json.dumps(json.loads((tmp_path / "answers.json").read_text())["compare"])
    assert "m-small:" in capsys.readouterr().out
