"""Ask a job's output whether a failed attempt committed to it.

An output's `commit_check` (config/job_outputs.yaml) names a check. The command behind
the name is a setting of the process that judges, REMEDIATOR_COMMIT_CHECK_<NAME>, so
that nothing stored in the ledger is ever run. It is split like a shell would split it
and run without one, with these placeholders filled in:

    {identifier} {kind}     the output, as declared
    {app_id}                the attempt's Spark application id
    {unit}                  the unit the attempt submitted (the SparkApplication)
    {job} {run_key} {attempt}   the run, as the scheduler names it
    {started_at} {failed_at}    when the attempt started and ended

The command answers on its last line of output, and must exit 0:

    not_committed    the output holds nothing this attempt wrote
    committed        it does

Anything else is no answer: another line, another exit code, a timeout, a command that
is not configured, a placeholder with no value for this attempt.

One check ships: `iceberg`, for an output of kind iceberg_table (iceberg_check.py). It
needs no command; it is run the same way, as a process of its own under the same
timeout. A command set as REMEDIATOR_COMMIT_CHECK_ICEBERG replaces it.
"""
from __future__ import annotations

import re
import shlex
import string
import subprocess

from remediator import config, iceberg_check

NOT_COMMITTED, COMMITTED, UNKNOWN = "not_committed", "committed", "unknown"
NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,40}")
# The checks that ship: name -> (the kind of output it is for, its command line).
BUILTIN = {"iceberg": ("iceberg_table", iceberg_check.argv_for)}
WHY_PREFIX = "why: "


def ask(output: dict, facts: dict, run=None) -> tuple[str, str]:
    """Run one output's commit check.

    Args:
        output: kind, identifier and commit_check of a declared output.
        facts: the placeholders' values for this attempt (see above), without the
            output's own.
        run: stands in for subprocess.run in tests.

    Returns:
        (NOT_COMMITTED, COMMITTED or UNKNOWN; why, when there is no answer).
    """
    name = (output.get("commit_check") or "").strip()
    if not name:
        return UNKNOWN, "no commit_check is declared"
    if not NAME_RE.fullmatch(name):
        return UNKNOWN, "its commit_check is not the name of a check"
    template = config.commit_check_command(name)
    if not template and name in BUILTIN:
        return _builtin(name, output, facts, run)
    if not template:
        return UNKNOWN, f"no command is set for commit_check '{name}'"
    values = {**facts, "identifier": output.get("identifier"), "kind": output.get("kind")}
    try:
        argv = []
        for part in shlex.split(template):
            fields = [f for _, f, _, _ in string.Formatter().parse(part) if f is not None]
            missing = [f for f in fields if values.get(f) in (None, "")]
            if missing:
                return UNKNOWN, f"'{missing[0]}' is not known for this attempt"
            argv.append(part.format(**{f: values[f] for f in fields}))
    except (ValueError, KeyError, IndexError) as exc:
        return UNKNOWN, f"the command for '{name}' cannot be read ({type(exc).__name__})"
    if not argv:
        return UNKNOWN, f"no command is set for commit_check '{name}'"
    answer, why, _ = _run(name, argv, run)
    return answer, why


def _builtin(name: str, output: dict, facts: dict, run=None) -> tuple[str, str]:
    """Run a check that ships. Unlike a configured command it may answer `unknown` and
    say why on the line before; that sentence is the check's own and names no output."""
    kind, argv_for = BUILTIN[name]
    if output.get("kind") != kind:
        return UNKNOWN, f"commit_check '{name}' is for an output of kind {kind}"
    answer, why, lines = _run(name, argv_for(output, facts), run)
    if answer == UNKNOWN and lines and lines[-1] == UNKNOWN:
        said = lines[-2][len(WHY_PREFIX):] if len(lines) > 1 and lines[-2].startswith(WHY_PREFIX) else ""
        return UNKNOWN, said or why
    return answer, why


def _run(name: str, argv: list[str], run=None) -> tuple[str, str, list[str]]:
    """Run a check's command. Returns (the answer; why there is none; its output lines)."""
    try:
        done = (run or subprocess.run)(argv, capture_output=True, text=True, timeout=config.COMMIT_CHECK_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return UNKNOWN, f"'{name}' did not answer in {config.COMMIT_CHECK_TIMEOUT_S:g}s", []
    except OSError as exc:
        return UNKNOWN, f"'{name}' could not be run ({type(exc).__name__})", []
    if done.returncode != 0:
        return UNKNOWN, f"'{name}' exited {done.returncode}", []
    lines = [line.strip() for line in (done.stdout or "").splitlines() if line.strip()]
    answer = lines[-1] if lines else ""
    if answer not in (NOT_COMMITTED, COMMITTED):
        return UNKNOWN, f"'{name}' gave no answer", lines
    return answer, "", lines


def ask_all(outputs: list[dict], facts: dict, run=None) -> tuple[str, str]:
    """Ask every output of a job. The attempt counts as not committed only if every
    output has a check and every check says so; one 'committed' decides the other way.

    Returns:
        (NOT_COMMITTED, COMMITTED or UNKNOWN; a sentence for the decision's reason. It
        names the kind of an output, never the output).
    """
    if not outputs:
        return UNKNOWN, "no output is declared"
    if not any((o.get("commit_check") or "").strip() for o in outputs):
        return UNKNOWN, "no output declares a commit_check"
    unknown = None
    for o in outputs:
        answer, why = ask(o, facts, run)
        if answer == COMMITTED:
            return COMMITTED, f"the commit_check of an output ({o.get('kind')}) says this " \
                              f"attempt committed"
        if answer == UNKNOWN and unknown is None:
            unknown = f"the commit_check of an output ({o.get('kind')}) gave no answer: {why}"
    if unknown:
        return UNKNOWN, unknown
    return NOT_COMMITTED, (f"the commit_check of every output ({len(outputs)}) says this "
                           f"attempt did not commit")
