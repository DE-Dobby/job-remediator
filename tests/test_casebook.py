import datetime
import json
import os
import subprocess
import sys

import pytest

from examples.casebook_month import audit, observation, replay
from remediator import casebook

NOW = datetime.datetime.fromisoformat("2026-02-01T00:00:00+00:00")
QUERY = dict(job="orders", error_code="source_missing", stage="collect", env="lab",
             target="daily", schema="v1", job_version="a", write_state="empty", input_size=10)


def pair(n, result="resolved", **changes):
    ids = dict(case_id=f"c{n}", input_ref=f"batch{n}")
    incident = dict(type="case", **ids, **QUERY, occurred_at="2026-01-01T00:00:00Z",
                    action="wait_for_delivery")
    incident.update(changes)
    confirmation = dict(type="confirm", **ids, reviewed=True, applied=True,
                        same_input_result=result, confirmed_at="2026-01-02T00:00:00Z")
    confirmation["input_ref"] = incident["input_ref"]
    return [incident, confirmation]


def ask(tmp_path, events, **changes):
    path = tmp_path / "book"
    path.write_text("\n".join(map(json.dumps, events)))
    cases, errors = casebook.load(path)
    assert not errors
    return casebook.advise(cases, as_of=NOW, **{**QUERY, **changes})


def test_only_confirmed_as_of_the_question(tmp_path):
    future = pair(3)
    future[1]["confirmed_at"] = "2026-03-01T00:00:00Z"
    later = pair(4, later_success=True)[:1]
    events = pair(1) + pair(2, input_ref="batch1") + future + later
    assert ask(tmp_path, [])["reason"] == "no_case"
    assert ask(tmp_path, later)["reason"] == "later_success_only"
    assert ask(tmp_path, events)["reason"] == "insufficient_samples"
    assert ask(tmp_path, events + pair(5))["reason"] == "missing_signal"
    assert ask(tmp_path, events + pair(5), **observation(QUERY, NOW, "complete"))["verdict"] == "recommend"
    assert ask(tmp_path, events + pair(5) + pair(6, "unresolved"))["reason"] == "conflicting"
    assert ask(tmp_path, events + pair(5) + pair(6, action="restore_source"))["reason"] == "ambiguous"
    assert ask(tmp_path, pair(1, "unresolved"))["reason"] == "ineffective"


@pytest.mark.parametrize("field", casebook.CONTEXT)
def test_missing_and_different_context(tmp_path, field):
    events = pair(1) + pair(2)
    assert ask(tmp_path, events, **{field: None})["reason"] == "missing_context"
    expected = "verify_writes" if field == "write_state" else "context_changed"
    assert ask(tmp_path, events, **{field: "changed"})["reason"] == expected
    assert ask(tmp_path, pair(1, **{field: None}))["reason"] == "incomplete"


def test_scope_and_limits(tmp_path):
    events = pair(1) + pair(2)
    assert ask(tmp_path, events, job="orders2")["reason"] == "other_job"
    assert ask(tmp_path, events, error_code="unknown")["reason"] == "no_case"
    assert ask(tmp_path, events, input_size=31)["reason"] == "scale_changed"
    assert ask(tmp_path, events, max_age_days=7)["reason"] == "stale"
    for options in (dict(scale=float("nan")), dict(input_size=float("inf")), dict(min_support=1)):
        with pytest.raises(casebook.CaseError):
            ask(tmp_path, events, **options)


def test_cli(tmp_path, capsys):
    path = tmp_path / "cases"
    query = [arg for k, v in QUERY.items() for arg in ("--" + k.replace("_", "-"), str(v))]

    def run(command, *args):
        return casebook.main([command, "--file", str(path), *args])

    for n in ("1", "2"):
        ids = ["--case-id", n, "--input-ref", n]
        assert run("record", *query, *ids, "--action", "wait_for_delivery",
                   "--occurred-at", "2026-01-01T00:00:00Z") == 0
        flags = ["--reviewed", "--applied", "--same-input-result", "resolved"]
        assert run("confirm", "--case-id", n, "--input-ref", "other", *flags) == 2
        assert run("confirm", *ids, *flags, "--confirmed-at", "2000-01-01T00:00:00Z") == 2
        assert run("confirm", *ids, *flags, "--confirmed-at", "2026-01-02T00:00:00Z") == 0
        assert run("confirm", *ids, *flags) == 2
    assert run("check") == 0
    capsys.readouterr()
    assert run("advise", *query, "--as-of", NOW.isoformat(), "--json") == 0
    result = json.loads(capsys.readouterr().out)
    assert result["advice_only"] and len(result["evidence"]) == 2
    assert "supply --input-ref" in casebook.format_text(result)
    obs = observation(QUERY, NOW, "complete")
    signal = tmp_path / "signal"
    signal.write_text(json.dumps(obs["signal"]))
    args = ["--signal", str(signal), "--producer", "export", "--input-ref", obs["input_ref"],
            "--as-of", NOW.isoformat()]
    assert run("advise", *query, *args) == 0
    assert "recommend: wait_for_delivery" in capsys.readouterr().out
    signal.write_text('{"run":"SENSITIVE","run":"failed"}')
    assert run("advise", *query, *args) == 2
    assert "SENSITIVE" not in capsys.readouterr().err
    with path.open("a") as stream:
        print(json.dumps(pair(3, action="echo sensitive")[0]), file=stream)
    assert run("check") == 1
    assert run("advise", *query) == 2
    captured = capsys.readouterr()
    assert "sensitive" not in captured.out + captured.err


def test_chronological_replay(tmp_path):
    replayed = replay(tmp_path)
    assert replayed["scores"] == {"rules": dict(correct=8, wrong=2, hold=20, suggestions=10),
                                  "history": dict(correct=16, wrong=0, hold=14, suggestions=16)}
    days = replayed["days"]
    assert all(not d["history"] for d in days[:6])
    assert days[6]["history"] == "wait_for_delivery"
    assert all(not days[d - 1]["history"] for d in (13, 14, 15, 19, 20, 24))
    assert days[24]["reason"] == "check_upstream" and days[24]["history"] is None
    assert days[27]["reason"] == "ambiguous"
    assert replayed["local_checks"] == dict(duplicates=0, missing=0, extra=0,
                                            partial_missing=12, blind_append_duplicates=4)
    assert audit([(1, 2), (2, 4)], [(1, 2), (1, 2)]) == dict(duplicates=1, missing=1, extra=1)


@pytest.mark.parametrize("kind, reason", [
    ("wrong_job", "different_signal"), ("wrong_date", "different_signal"),
    ("future", "future_signal"), ("stale", "old_signal"), ("expired", "deadline_passed"),
    ("conflicting", "signal_conflict"), ("failed", "check_upstream"),
])
def test_delivery_check(tmp_path, kind, reason):
    answer = ask(tmp_path, pair(1) + pair(2), **observation(QUERY, NOW, kind))
    assert answer["reason"] == reason and answer["action"] is None
    assert "hold" in casebook.format_text(answer)


@pytest.mark.parametrize("field", ["job", "target", "env", "schema", "observed_at",
                                   "complete", "run", "deadline", "extra"])
def test_untrusted_signal(tmp_path, field):
    obs = observation(QUERY, NOW, "complete")
    obs["signal"][field] = "SENSITIVE"
    result = ask(tmp_path, pair(1) + pair(2), **obs)
    assert result["action"] is None and "SENSITIVE" not in json.dumps(result)


def test_repeated_partial_load(tmp_path):
    fields = dict(error_code="connection_lost", write_state="partial", stage="load")
    cases = sum((pair(n, action="reconcile_load", **fields) for n in (1, 2)), [])
    assert ask(tmp_path, cases, **fields)["reason"] == "verify_writes"


@pytest.mark.parametrize("fresh, signals, correct, held", [
    (True, True, 1, 11), (True, False, 0, 12), (False, False, 12, 18),
])
def test_ablation(tmp_path, fresh, signals, correct, held):
    result = replay(tmp_path, fresh=fresh, signals=signals)
    assert result["scores"]["history"] == dict(correct=correct, wrong=0, hold=held, suggestions=correct)
    if fresh:
        assert result["local_checks"] == dict(duplicates=0, missing=0, extra=0,
                                              partial_missing=9, blind_append_duplicates=2)


@pytest.mark.parametrize("log, code, stage", [
    ("stage=ingest\nFileNotFoundError", "source_missing", "collect"),
    ("INSERT INTO t\nserver closed the connection unexpectedly", "connection_lost", "load"),
    ("no such column", "column_missing", None),
    ("stage=load stage=ingest\nFileNotFoundError", None, None),
    ("FileNotFoundError\npermission denied", None, None),
    ("unknown", None, None),
])
def test_log_handoff(tmp_path, log, code, stage):
    path = tmp_path / "book"
    path.touch()
    result = subprocess.run(
        [sys.executable, "-m", "remediator.casebook", "advise", "--file", str(path),
         "--job", "orders", "--log", "-", "--json"],
        env={**os.environ, "REMEDIATOR_DB_PORT": "SENSITIVE"},
        input=log + "\npassword=SENSITIVE\ninput_rows=100", text=True, capture_output=True)
    assert "SENSITIVE" not in result.stdout + result.stderr
    assert not path.read_bytes()
    if not code:
        assert result.returncode == 2
        return
    assert result.returncode == 0
    answer = json.loads(result.stdout)
    assert answer["error_code"] == code and answer["action"] is None
    assert answer["from_log"].get("stage") == stage
    assert ("stage" in answer["missing"]) == (stage is None)
    assert "input_size" in answer["missing"]


def test_log_to_history(tmp_path, capsys):
    book = tmp_path / "book"
    book.write_text("\n".join(map(json.dumps, pair(1) + pair(2))))
    log = tmp_path / "attempt"
    log.write_text("stage=ingest\nFileNotFoundError: SENSITIVE")
    signal = tmp_path / "observation"
    obs = observation(QUERY, NOW, "complete")
    signal.write_text(json.dumps(obs["signal"]))
    args = ["advise", "--file", str(book), "--log", str(log), "--job", "orders",
            "--target", "daily", "--env", "lab", "--schema", "v1", "--job-version", "a",
            "--input-size", "10", "--write-state", "empty", "--as-of", NOW.isoformat(),
            "--input-ref", obs["input_ref"], "--producer", "export", "--signal", str(signal)]
    assert casebook.main(args) == 0
    assert casebook.main(args + ["--stage", "load"]) == 2
    assert casebook.main(args + ["--error-code", "other"]) == 2
    output = capsys.readouterr()
    assert "recommend: wait_for_delivery" in output.out
    assert "SENSITIVE" not in output.out + output.err


@pytest.mark.parametrize("kind, source", [
    (None, "schedule"), ("stale", "run ledger"), ("wrong_job", "schedule"),
    ("wrong_date", "batch date"), ("conflicting", "producer owner"),
    ("expired", "transfer receipt"), ("future", "producer clock"), ("failed", "upstream owner"),
])
def test_hold_instructions(tmp_path, kind, source):
    extra = observation(QUERY, NOW, kind) if kind else {}
    result = ask(tmp_path, pair(1) + pair(2), **extra)
    assert result["action"] is None
    instruction, = result["next_checks"]
    assert source in instruction and instruction in casebook.format_text(result)


def test_local_recheck(tmp_path, capsys):
    book = tmp_path / "book"
    original = "\n".join(map(json.dumps, pair(1) + pair(2)))
    book.write_text(original)
    args = [arg for k, v in QUERY.items() for arg in ("--" + k.replace("_", "-"), str(v))]
    first = observation(QUERY, NOW, "stale")
    later = NOW + datetime.timedelta(minutes=5)

    def check(at, snapshot, expected):
        path = tmp_path / "snapshot"
        path.write_text(json.dumps(snapshot))
        assert casebook.main(["advise", "--file", str(book), *args, "--json",
                              "--input-ref", first["input_ref"], "--producer", first["producer"],
                              "--as-of", at.isoformat(), "--signal", str(path)]) == 0
        answer = json.loads(capsys.readouterr().out)
        assert answer["reason"] == expected
        assert answer["action"] == (None if expected else "wait_for_delivery")
        assert bool(answer["next_checks"]) == bool(expected)
        assert book.read_text() == original

    check(NOW, first["signal"], "old_signal")
    check(later, first["signal"], "old_signal")
    fresh = dict(first["signal"], observed_at=later.isoformat())
    check(NOW, fresh, "future_signal")
    check(later, dict(fresh, input_ref="wrong"), "different_signal")
    check(later, dict(fresh, run="failed"), "signal_conflict")
    check(later, dict(fresh, run="failed", complete=False), "check_upstream")
    check(later, fresh, None)
    check(NOW + datetime.timedelta(minutes=10), fresh, "deadline_passed")
