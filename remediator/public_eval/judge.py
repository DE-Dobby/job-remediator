"""The remediator's judgment of one failed attempt, with no database and no cluster.

It is the same code a real judgment runs, up to the rule's answer: the Spark job type
classifies the error content and rules.choose() picks the action from the bundled copy of
the seed rules (the one `remediator demo` uses). What it leaves out: the ledger (attempt
counts, recurrence, incidents), the declared output of a job (every attempt of a public
trace is taken as safe to re-run, as a MapReduce task attempt is by design), the commit
checks and the judges. So it answers "what do the rules say about this failure", not
"what would the whole system do".
"""
from __future__ import annotations

import copy
import functools
import json
from importlib import resources

from remediator import demo, rules
from remediator.jobtypes.spark import JOB_TYPE, collector

_HIST = {"failed_stages": [], "executor_peaks": [], "sql_ops": [], "sql_has_python": False}


@functools.lru_cache(maxsize=1)
def _skeleton() -> dict:
    case = json.loads(resources.files("remediator.demo").joinpath("samples.json")
                      .read_text(encoding="utf-8"))["cases"][0]
    ev = case["evidence"]
    ev["executors"], ev["driver"], ev["oom_killed"], ev["jvm_oom_exit"] = [], {}, [], []
    ev["history"] = copy.deepcopy(_HIST)
    return ev


@functools.lru_cache(maxsize=1)
def ruleset() -> dict:
    return demo.load()[0]


def evidence(text: str = "", evicted: bool = False) -> dict:
    """Collector-shaped evidence for a failure known only by its error content.

    Args:
        text: the log text of the failed attempt.
        evicted: the scheduler said the attempt was taken away (a pod-style `Evicted`).
    """
    ev = copy.deepcopy(_skeleton())
    ev["log"] = collector.parse_log(text or "")
    if evicted:
        ev["executors"] = [{"pod_name": "attempt", "executor_id": "1", "role": "executor",
                            "exit_code": 143, "reason": "Error", "pod_reason": "Evicted"}]
    return ev


def judge(text: str = "", evicted: bool = False, ruleset_: dict | None = None) -> dict:
    """Judge one failure: {error_code, mode, action, delay_s, allow}.

    `allow` is True when the rules would re-run (retry, retry_after, or adjust one
    setting and re-run) and False when they escalate.
    """
    rs = ruleset_ or ruleset()
    ev = evidence(text, evicted)
    cls = JOB_TYPE.classify(ev)
    code = cls["error_code"]
    sug = rules.choose(code, rs["retryable"].get(code),
                       [r for r in rs["rules"] if r["error_code"] == code],
                       ev["config"], cls["failure_mode"], JOB_TYPE.current_value,
                       getattr(JOB_TYPE, "default_value", None))
    action = sug["action"]
    return {"error_code": code, "mode": cls["failure_mode"], "action": action,
            "delay_s": sug.get("delay_s"), "allow": action != rules.ESCALATE}


def judge_attempt(a, ruleset_: dict | None = None) -> dict:
    """Judge a trace attempt (traces.Attempt). The scheduler's own word that it took the
    attempt away (Google's EVICT) is the evicted flag; the other traces carry only text."""
    evicted = (a.meta or {}).get("end_event") == "EVICT"
    return judge(a.text, evicted, ruleset_)
