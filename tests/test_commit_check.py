"""An output's commit_check: a named command of this process's settings that says
whether a failed attempt committed (remediator/commit_check.py). The commands here are
real processes of this Python."""
import subprocess
import sys

import pytest

from remediator import commit_check, config
from remediator.commit_check import COMMITTED, NOT_COMMITTED, UNKNOWN, ask, ask_all

FACTS = {"app_id": "spark-0123", "unit": "orders-ab12-t1", "job": "orders", "run_key": "r1",
         "attempt": 1, "started_at": "2026-12-14T01:00:00Z", "failed_at": "2026-12-14T01:05:00Z"}
ORDERS = {"kind": "iceberg_table", "identifier": "lake.sales.orders", "commit_check": "snapshot"}


def says(*lines, rc=0):
    """A command that prints its arguments, then these lines, and exits rc."""
    code = f"import sys; print(*sys.argv[1:]); print({chr(10).join(lines)!r}); sys.exit({rc})"
    return f"{sys.executable} -c {code!r} {{identifier}} {{app_id}}"


@pytest.fixture
def commands(monkeypatch):
    table = {}
    monkeypatch.setattr(config, "commit_check_command", lambda name: table.get(name))
    monkeypatch.setattr(config, "COMMIT_CHECK_TIMEOUT_S", 20.0)
    return table


@pytest.mark.parametrize("line", [NOT_COMMITTED, COMMITTED])
def test_the_last_line_of_the_command_is_the_answer(commands, line):
    commands["snapshot"] = says("looked at 14 snapshots", line)
    assert ask(ORDERS, FACTS) == (line, "")


def test_the_command_gets_the_output_and_the_attempt(commands):
    seen = []

    def run(argv, **kw):
        seen.append((argv, kw["timeout"]))
        return subprocess.CompletedProcess(argv, 0, "not_committed\n", "")
    commands["snapshot"] = "check-iceberg --table {identifier} --app={app_id} '{kind} {attempt}'"
    assert ask(ORDERS, FACTS, run)[0] == NOT_COMMITTED
    assert seen == [(["check-iceberg", "--table", "lake.sales.orders", "--app=spark-0123",
                      "iceberg_table 1"], 20.0)]


def test_what_an_output_is_called_cannot_add_arguments_or_reach_a_shell(commands):
    seen = []
    commands["snapshot"] = "check {identifier}"
    out = {**ORDERS, "identifier": "t; rm -rf / $(id) --force {app_id}"}
    ask(out, FACTS, lambda argv, **kw: seen.append(argv) or subprocess.CompletedProcess(argv, 1))
    assert seen == [["check", "t; rm -rf / $(id) --force {app_id}"]]


@pytest.mark.parametrize("lines, rc, why", [
    (["committed", "done"], 0, "'snapshot' gave no answer"),
    (["Not_Committed"], 0, "'snapshot' gave no answer"),
    ([""], 0, "'snapshot' gave no answer"),
    (["not_committed"], 3, "'snapshot' exited 3"),              # an answer, but it failed
])
def test_anything_else_is_no_answer(commands, lines, rc, why):
    commands["snapshot"] = says(*lines, rc=rc)
    assert ask(ORDERS, FACTS) == (UNKNOWN, why)


def test_a_check_with_no_command_a_missing_program_or_a_timeout_is_no_answer(commands):
    assert ask(ORDERS, FACTS) == (UNKNOWN, "no command is set for commit_check 'snapshot'")
    commands["snapshot"] = "/no/such/program {identifier}"
    assert ask(ORDERS, FACTS) == (UNKNOWN, "'snapshot' could not be run (FileNotFoundError)")

    def slow(argv, **kw):
        raise subprocess.TimeoutExpired(argv, kw["timeout"])
    assert ask(ORDERS, FACTS, slow) == (UNKNOWN, "'snapshot' did not answer in 20s")


def test_an_attempt_the_command_could_not_name_is_not_asked_about(commands):
    """No Spark application id: a check that ran anyway would answer for no attempt."""
    commands["snapshot"] = "check {identifier} {app_id}"
    called = []
    assert ask(ORDERS, {**FACTS, "app_id": ""}, called.append) == (
        UNKNOWN, "'app_id' is not known for this attempt")
    commands["snapshot"] = "check {identifier} {no_such_fact}"
    assert ask(ORDERS, FACTS, called.append)[0] == UNKNOWN and not called


@pytest.mark.parametrize("declared", [
    None, "", "SELECT max(id) FROM t", "snapshots of the table", "../x"])
def test_a_commit_check_that_is_not_a_name_runs_nothing(commands, declared):
    """Free text written before checks had names, or anything else in the ledger."""
    commands[declared] = "true"
    called = []
    assert ask({**ORDERS, "commit_check": declared}, FACTS, called.append)[0] == UNKNOWN
    assert not called


def test_the_command_is_a_setting_of_this_process(monkeypatch):
    monkeypatch.setenv("REMEDIATOR_COMMIT_CHECK_SNAPSHOT", "check {identifier}")
    assert config.commit_check_command("snapshot") == "check {identifier}"
    assert config.commit_check_command("no_such_check_anywhere") is None


# ---------------------------------------------------------------- all outputs of a job

AUDIT = {"kind": "path", "identifier": "s3a://lake/audit/", "commit_check": "marker"}


def test_every_output_has_to_say_it_was_not_committed(commands):
    commands.update(snapshot=says(NOT_COMMITTED), marker=says(NOT_COMMITTED))
    answer, why = ask_all([ORDERS, AUDIT], FACTS)
    assert answer == NOT_COMMITTED
    assert why == "the commit_check of every output (2) says this attempt did not commit"


def test_one_output_that_was_committed_decides(commands):
    commands.update(snapshot=says(NOT_COMMITTED), marker=says(COMMITTED))
    assert ask_all([ORDERS, AUDIT], FACTS) == (
        COMMITTED, "the commit_check of an output (path) says this attempt committed")


def test_an_output_without_an_answer_leaves_it_open_and_names_no_output(commands):
    commands.update(snapshot=says(NOT_COMMITTED))
    answer, why = ask_all([ORDERS, {**AUDIT, "commit_check": None}], FACTS)
    assert answer == UNKNOWN
    assert why == ("the commit_check of an output (path) gave no answer: "
                   "no commit_check is declared")
    assert "s3a://" not in why and "lake.sales" not in why


def test_a_committed_output_is_found_behind_one_that_did_not_answer(commands):
    commands.update(marker=says(COMMITTED))
    assert ask_all([ORDERS, AUDIT], FACTS)[0] == COMMITTED


def test_a_job_with_no_check_at_all_runs_nothing(commands):
    called = []
    assert ask_all([], FACTS, called.append) == (UNKNOWN, "no output is declared")
    assert ask_all([{**ORDERS, "commit_check": None}], FACTS, called.append) == (
        UNKNOWN, "no output declares a commit_check")
    assert not called
