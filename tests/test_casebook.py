import datetime
import json

import pytest

from examples.casebook_month import audit, replay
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
    assert ask(tmp_path, events + pair(5))["verdict"] == "recommend"
    assert ask(tmp_path, events + pair(5) + pair(6, "unresolved"))["reason"] == "conflicting"
    assert ask(tmp_path, events + pair(5) + pair(6, action="restore_source"))["reason"] == "ambiguous"
    assert ask(tmp_path, pair(1, "unresolved"))["reason"] == "ineffective"


@pytest.mark.parametrize("field", casebook.CONTEXT)
def test_missing_and_different_context(tmp_path, field):
    events = pair(1) + pair(2)
    assert ask(tmp_path, events, **{field: None})["reason"] == "missing_context"
    assert ask(tmp_path, events, **{field: "changed"})["reason"] == "context_changed"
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
        assert run("record", *query, *ids, "--action", "wait_for_delivery") == 0
        flags = ["--reviewed", "--applied", "--same-input-result", "resolved"]
        assert run("confirm", "--case-id", n, "--input-ref", "other", *flags) == 2
        assert run("confirm", *ids, *flags, "--confirmed-at", "2000-01-01T00:00:00Z") == 2
        assert run("confirm", *ids, *flags) == 0
        assert run("confirm", *ids, *flags) == 2
    assert run("check") == 0
    capsys.readouterr()
    assert run("advise", *query, "--json") == 0
    result = json.loads(capsys.readouterr().out)
    assert result["advice_only"] and len(result["evidence"]) == 2
    assert "recommend: wait_for_delivery" in casebook.format_text(result)
    with path.open("a") as stream:
        print(json.dumps(pair(3, action="echo sensitive")[0]), file=stream)
    assert run("check") == 1
    assert run("advise", *query) == 2
    captured = capsys.readouterr()
    assert "sensitive" not in captured.out + captured.err


def test_chronological_replay(tmp_path):
    replayed = replay(tmp_path)
    assert replayed["scores"] == {"rules": dict(correct=8, wrong=2, hold=20, suggestions=10),
                                  "history": dict(correct=16, wrong=1, hold=13, suggestions=17)}
    days = replayed["days"]
    assert all(not d["history"] for d in days[:6])
    assert days[6]["history"] == "wait_for_delivery"
    assert all(not days[d - 1]["history"] for d in (13, 14, 15, 19, 20, 24))
    assert days[24]["history"] != days[24]["operator"]
    assert days[27]["reason"] == "ambiguous"
    assert replayed["local_checks"] == dict(duplicates=0, missing=0, extra=0,
                                            partial_missing=12, blind_append_duplicates=4)
    assert audit([(1, 2), (2, 4)], [(1, 2), (1, 2)]) == dict(duplicates=1, missing=1, extra=1)
