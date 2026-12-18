"""`remediator demo`: judge three bundled sample failures offline.

No cluster, no Postgres, no API key and no network. The samples (samples.json) are the
public collector-output fixtures of the test suite, each with the declaration of its job's
output. The rules are a copy of the seed in infra/sql/02-ops-seed.sql (rules.json; a test
keeps it so). Each sample goes through the same code a real judgment does: the Spark job
type classifies the evidence, rules.choose() picks the rule's answer and core.rerun_gate()
asks whether a re-run may go ahead given the job's declared output.

It is a simulation. Nothing is submitted, stored or re-run, there is no attempt count,
and the commit checks of a declared output are not asked.
"""
from __future__ import annotations

import copy
import json
from importlib import resources

from remediator import core, rules
from remediator.jobtypes.spark import JOB_TYPE

WIDTH = 100


def load() -> tuple[dict, list[dict]]:
    """Read the bundled rules and samples: ({'retryable', 'rules'}, [case, ...])."""
    here = resources.files(__package__)
    return (json.loads(here.joinpath("rules.json").read_text(encoding="utf-8")),
            json.loads(here.joinpath("samples.json").read_text(encoding="utf-8"))["cases"])


def judge(case: dict, ruleset: dict) -> dict:
    """Judge one sample. Returns what the demo prints: error, evidence, declared, decision,
    reason, and the raw classification and suggestion."""
    ev = copy.deepcopy(case["evidence"])
    cls = JOB_TYPE.classify(ev)
    code = cls["error_code"]
    sug = rules.choose(code, ruleset["retryable"].get(code),
                       [r for r in ruleset["rules"] if r["error_code"] == code],
                       ev["config"], cls["failure_mode"], JOB_TYPE.current_value,
                       getattr(JOB_TYPE, "default_value", None))
    action = sug["action"]
    if action == rules.ESCALATE:
        decision, reason = "escalate", sug["no_suggest_reason"]
    else:
        written = core._written(JOB_TYPE, ev, cls)
        no_write = written["why"] if written["verdict"] == "none" else None
        stop, _, note = core.rerun_gate(
            case["rerun_safe"], action, cls, no_write, unknown="escalate", no_write_errors=(),
            seen=None if no_write else written["why"])
        if stop:
            decision, reason = "escalate (no re-run)", stop
        elif action == rules.ADJUST:
            decision = (f"adjust {sug['suggest_path']} {sug['suggest_from']} -> "
                        f"{sug['suggest_to']}, then re-run")
            reason = note or (f"the rule for {code} moves {sug['suggest_path']} one step "
                              f"{sug['direction']}, and the job's output is safe to write again")
        elif action == rules.RETRY_AFTER:
            decision = f"re-run as-is after {sug['delay_s']}s"
            reason = note or (f"the rule for {code} waits, then re-runs unchanged; the job's "
                              f"output is safe to write again")
        else:
            decision, reason = "re-run as-is", note or "retrying as-is"
    return {"error": f"{code} / {cls['failure_mode']}", "evidence": cls["evidence"],
            "declared": f"{case['output']}  rerun_safe={case['rerun_safe']}",
            "decision": decision, "reason": reason, "cls": cls, "sug": sug}


def _wrap(label: str, text: str, indent: str = "  ") -> str:
    head = f"{indent}{label:<9}: "
    pad = " " * len(head)
    words, lines, line = str(text).split(), [], head
    for w in words:
        if len(line) + len(w) + 1 > WIDTH and line.strip():
            lines.append(line)
            line = pad
        line += ("" if line in (head, pad) else " ") + w
    lines.append(line)
    return "\n".join(lines)


def run(out=print) -> int:
    """Judge the bundled samples and print one block each. Returns the exit code."""
    ruleset, cases = load()
    out("remediator demo: 3 bundled sample failures, judged offline by the real rules.")
    out("A simulation: nothing is submitted, stored or re-run.")
    for i, case in enumerate(cases, 1):
        r = judge(case, ruleset)
        out("")
        out(f"[{i}/{len(cases)}] {case['job']}: {case['title']}")
        out(_wrap("detected", r["error"]))
        first = r["evidence"][0]
        out(_wrap("evidence", first if len(first) <= 130 else first[:127] + "..."))
        out(_wrap("output", r["declared"]))
        out(_wrap("decision", r["decision"]))
        out(_wrap("reason", r["reason"]))
    out("")
    out("This was a simulation. For a real run: docs/install.md.")
    return 0
