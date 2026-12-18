"""`remediator demo`: three bundled samples judged offline."""
import json
import pathlib

import pytest

from remediator import cli, demo

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


def test_the_three_samples_end_in_an_adjustment_a_delay_and_a_block():
    ruleset, cases = demo.load()
    got = [demo.judge(c, ruleset) for c in cases]
    assert [(r["sug"]["action"], r["decision"]) for r in got] == [
        ("adjust", "adjust driver.memory 1g -> 1536m, then re-run"),
        ("retry_after", "re-run as-is after 120s"),
        ("retry_after", "escalate (no re-run)")]
    assert "declared rerun_safe=no" in got[2]["reason"]
    assert all(r["error"] and r["evidence"] and r["reason"] for r in got)


def test_the_command_prints_each_error_evidence_decision_and_reason(capsys):
    assert cli.main(["demo"]) == 0
    out = capsys.readouterr().out
    assert out.count("detected :") == out.count("evidence :") == 3
    assert out.count("decision :") == out.count("reason   :") == 3
    assert "A simulation" in out and "[3/3] orders_daily" in out


def test_the_demo_ignores_the_environment_of_the_machine(monkeypatch, capsys):
    monkeypatch.setenv("REMEDIATOR_NO_WRITE_ERRORS", "commit_conflict")
    monkeypatch.setenv("REMEDIATOR_RERUN_UNKNOWN", "allow")
    cli.main(["demo"])
    assert "escalate (no re-run)" in capsys.readouterr().out


def test_the_bundled_rules_are_the_seeded_ones():
    """tests/fixtures/rules.json is kept equal to infra/sql/02-ops-seed.sql by
    test_ledger_db.py; the demo's copy must follow it."""
    ruleset, _ = demo.load()
    want = json.loads((FIXTURES / "rules.json").read_text())
    assert ruleset == {"retryable": want["retryable"], "rules": want["rules"]}


@pytest.mark.parametrize("n, fixture", [(0, "driver_broadcast"), (1, "s3_slowdown"),
                                        (2, "commit_conflict")])
def test_the_bundled_samples_are_the_public_fixtures(n, fixture):
    _, cases = demo.load()
    assert cases[n]["evidence"] == json.loads((FIXTURES / f"{fixture}.json").read_text())


def test_the_data_is_shipped_with_the_package():
    tomllib = pytest.importorskip("tomllib")          # Python 3.11+
    meta = tomllib.loads((pathlib.Path(__file__).parent.parent / "pyproject.toml").read_text())
    setuptools = meta["tool"]["setuptools"]
    assert "remediator.demo" in setuptools["packages"]
    assert "*.json" in setuptools["package-data"]["remediator.demo"]
