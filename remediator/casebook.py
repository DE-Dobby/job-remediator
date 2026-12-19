"""Casebook: what, in the past, really fixed this job's failure; advice for a person.

A plain-text file (JSON lines) of past failures, the action a person took, and whether a
person confirmed that the action fixed the same input. For a current failure it lists the
actions that were *confirmed* to work on this job, with the cases as evidence, or says why
it holds back. It works for any batch job: no table format, scheduler or Spark is assumed,
and it needs no database.

It is advice and nothing else. It never runs anything, never changes a setting or a retry,
never says a re-run is safe, and nothing else in the remediator reads it. The only thing
it writes is a line it is told to append to its own file (`record`, `confirm`).

    python -m remediator.casebook advise  --file cases.jsonl --job J --error-code E
    python -m remediator.casebook record  --file cases.jsonl --case-id C --job J ...
    python -m remediator.casebook confirm --file cases.jsonl --case-id C ...
    python -m remediator.casebook check   --file cases.jsonl

What counts as evidence (a case is *confirmed*): a person reviewed the action, it was
applied, and the **same input** (`input_ref`) was seen to end resolved or unresolved. A
run that merely succeeded later (`later_success`) is not evidence; it is counted apart.
Nothing missing is guessed: a blank makes the case unusable for the question it is blank
for, and it is reported as such.

A case is used for a failure only when it is the same job, the same error type, the same
context (`env`, `job_version`, `target`, `schema`, `stage`, `write_state`),
an input of comparable size (within `scale` times), recent enough
(`max_age_days`) and known by `as_of`. The advice is a recommendation only with at least
`min_support` distinct inputs confirmed resolved by one action and no confirmed failure of
that action; otherwise it is a hold, with the reason. Free text is never stored or shown:
every name is a short token, and an action is a label for a person to look up, never a
command.
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
import os
import re
import sys

from remediator.redact import redact

TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}\Z")
RESULTS = ("resolved", "unresolved")
# A missing dimension cannot establish equivalence.
ACTIONS = ("wait_for_delivery", "restore_mapping", "reconcile_load", "restore_source",
           "wait_for_service", "correct_partition", "restore_dependency", "adapt_schema")
CONTEXT = ("env", "job_version", "target", "schema", "stage", "write_state")
DEFAULTS = {"min_support": 2, "max_age_days": 90.0, "scale": 3.0}
REASONS = ("no_case", "other_job", "unconfirmed", "later_success_only", "stale",
           "context_changed", "incomplete", "scale_changed")
HOLD_TEXT = {
    "verify_writes": "check the destination transaction log and reconcile committed batch keys, "
                     "counts and values against the manifest before considering another write",
    "missing_signal": "supply --input-ref and --producer from the schedule and --signal from the "
                      "producer run ledger and export manifest for that batch",
    "invalid_signal": "check the producer run ledger and export manifest for a single complete "
                      "snapshot with zoned times and a boolean completion marker",
    "different_signal": "compare the schedule with the producer manifest for the job, producer, "
                        "environment, target, schema and batch date. Discard mismatched evidence",
    "old_signal": "refresh both the producer run ledger and batch export marker together "
                  "(maximum age 15 minutes). Do not relabel an old observation",
    "future_signal": "check the producer clock and time zone against the incident timeline. "
                     "Obtain a snapshot observed no later than the question",
    "check_upstream": "inspect the failed producer run and batch export manifest with the upstream "
                      "owner. A missing marker does not prove the export was never created",
    "signal_conflict": "ask the producer owner to reconcile the run ledger and export marker "
                       "for the same batch and attempt. Keep holding while they disagree",
    "deadline_passed": "check the transfer receipt and destination path with the delivery owner. "
                       "Keep the original deadline and escalate the missed delivery",
    "action_mismatch": "history does not support waiting for a completed export",
    "ineffective": "the confirmed actions did not resolve the failure",
    "missing_context": "supply all context fields and input size",
    "no_case": "no past case of this job and error type",
    "other_job": "only other jobs had this error; their fixes are not carried over",
    "unconfirmed": "past cases were never confirmed by a person",
    "later_success_only": "past runs only succeeded later; that does not show what fixed them",
    "stale": "the confirmed cases are older than the allowed age",
    "context_changed": "the version, target, schema, stage, write state or environment differs from "
                       "the confirmed cases",
    "incomplete": "the confirmed cases lack a context field or the input size to compare",
    "scale_changed": "the input size differs too much from the confirmed cases",
    "insufficient_samples": "too few distinct inputs confirm one action",
    "conflicting": "confirmed cases disagree about the action",
    "ambiguous": "different actions have confirmed resolutions",
}
# the hold reason shown when nothing qualified, the most informative first
PRIORITY = ("scale_changed", "context_changed", "incomplete", "stale", "unconfirmed",
            "later_success_only", "other_job", "no_case")


class CaseError(ValueError):
    """A line or an argument that cannot be used."""


def _token(value, name: str) -> str:
    if not isinstance(value, str) or not TOKEN.match(value) or redact(value, hosts=True) != value:
        raise CaseError(f"{name} must be a short token of letters, digits and _.:-")
    return value


def _time(value, name: str) -> datetime.datetime:
    try:
        t = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        raise CaseError(f"{name} is not an ISO time") from None
    if t.tzinfo is None:
        raise CaseError(f"{name} needs a time zone (for example ...Z)")
    return t


def _size(value, name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise CaseError(f"{name} must be a positive number")
    if value > sys.float_info.max or not math.isfinite(value):
        raise CaseError(f"{name} must be finite")
    return float(value)


def _case(raw: dict) -> dict:
    """Validate a `case` line; return it with parsed times."""
    out = {k: _token(raw.get(k), k) for k in ("case_id", "job", "error_code", "action")}
    if out["action"] not in ACTIONS:
        raise CaseError("unknown action label")
    for k in (*CONTEXT, "input_ref"):
        out[k] = _token(raw[k], k) if raw.get(k) is not None else None
    out["occurred_at"] = _time(raw.get("occurred_at"), "occurred_at")
    out["input_size"] = _size(raw.get("input_size"), "input_size")
    out["later_success"] = raw.get("later_success") is True
    return out


def _confirm(raw: dict) -> dict:
    """Validate a `confirm` line."""
    if raw.get("reviewed") is not True or raw.get("applied") is not True:
        raise CaseError("a confirmation needs reviewed and applied to be true")
    if raw.get("same_input_result") not in RESULTS:
        raise CaseError("same_input_result must be resolved or unresolved")
    return {"case_id": _token(raw.get("case_id"), "case_id"),
            "input_ref": _token(raw.get("input_ref"), "input_ref"),
            "result": raw["same_input_result"],
            "confirmed_at": _time(raw.get("confirmed_at"), "confirmed_at")}


def _match(case: dict | None, conf: dict) -> None:
    if not case or case["input_ref"] != conf["input_ref"] or case["confirmation"]:
        raise CaseError("need an unconfirmed case with the same input")
    if conf["confirmed_at"] < case["occurred_at"]:
        raise CaseError("confirmation predates failure")


def load(path: str) -> tuple[list[dict], list[str]]:
    """Read a casebook file.

    Returns:
        (cases, problems). Each case has `confirmation` (the single valid one for its
        input, or None). A line that cannot be used is left out and named in problems by
        its line number only.
    """
    cases: dict[str, dict] = {}
    confirms: list[tuple[int, dict]] = []
    problems: list[str] = []
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
                kind = raw.get("type") if isinstance(raw, dict) else None
                if kind == "case":
                    c = _case(raw)
                    if c["case_id"] in cases:
                        raise CaseError("duplicate case_id")
                    cases[c["case_id"]] = {**c, "confirmation": None}
                elif kind == "confirm":
                    confirms.append((n, _confirm(raw)))
                else:
                    raise CaseError("type must be case or confirm")
            except (ValueError, TypeError, RecursionError) as exc:
                problems.append(f"line {n}: {exc if isinstance(exc, CaseError) else 'not JSON'}")
    for n, c in confirms:
        case = cases.get(c["case_id"])
        try:
            _match(case, c)
        except CaseError as exc:
            problems.append(f"line {n}: {exc}")
        else:
            case["confirmation"] = c
    return list(cases.values()), problems


def _count(cases: list[dict], q: dict, as_of: datetime.datetime, p: dict) -> tuple[dict, dict]:
    """Sort the cases for query q. Returns (excluded counts by reason, action -> tallies)."""
    excluded = dict.fromkeys(REASONS, 0)
    by_action: dict[str, dict] = {}
    for c in cases:
        if c["occurred_at"] > as_of:
            continue                                 # not yet happened: invisible
        conf = c["confirmation"]
        if conf and conf["confirmed_at"] > as_of:
            conf = None                              # confirmed after the question: not known yet
        if c["job"] != q["job"]:
            if c["error_code"] == q["error_code"]:
                excluded["other_job"] += 1
            continue
        if c["error_code"] != q["error_code"]:
            continue
        if conf is None:
            excluded["later_success_only" if c["later_success"] else "unconfirmed"] += 1
            continue
        if (as_of - c["occurred_at"]).total_seconds() > p["max_age_days"] * 86400:
            excluded["stale"] += 1
            continue
        if c["input_size"] is None or any(c[k] is None for k in CONTEXT):
            excluded["incomplete"] += 1
            continue
        if any(c[k] != q[k] for k in CONTEXT):
            excluded["context_changed"] += 1
            continue
        ratio = q["input_size"] / c["input_size"]
        if not 1 / p["scale"] <= ratio <= p["scale"]:
            excluded["scale_changed"] += 1
            continue
        a = by_action.setdefault(c["action"], {"resolved": {}, "unresolved": {}})
        a[conf["result"]][c["input_ref"]] = c
    return excluded, by_action


def _delivery_check(q, as_of, input_ref, producer, signal):
    if not input_ref or not producer or signal is None:
        return "missing_signal"
    scope = {k: q[k] for k in ("job", "env", "target", "schema")}
    scope.update(input_ref=_token(input_ref, "input_ref"), producer=_token(producer, "producer"))
    if not isinstance(signal, dict) or set(signal) != set(scope) | {
            "observed_at", "deadline", "run", "complete"}:
        return "invalid_signal"
    if any(signal[k] != v for k, v in scope.items()):
        return "different_signal"
    try:
        observed = _time(signal["observed_at"], "observed_at")
        deadline = _time(signal["deadline"], "deadline")
    except CaseError:
        return "invalid_signal"
    if observed > as_of:
        return "future_signal"
    if as_of - observed > datetime.timedelta(minutes=15):
        return "old_signal"
    if signal["run"] == "failed" and signal["complete"] is False:
        return "check_upstream"
    if signal["run"] != "succeeded" or signal["complete"] is not True:
        return "signal_conflict"
    if deadline <= as_of:
        return "deadline_passed"
    return None


def _unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise CaseError("duplicate signal field")
    return obj


def _read_signal(path):
    with open(path, encoding="utf-8") as stream:
        data = stream.read(8193)
    try:
        if len(data) <= 8192:
            obj = json.loads(data, object_pairs_hook=_unique_fields)
            if isinstance(obj, dict):
                return obj
    except (ValueError, RecursionError):
        pass
    raise CaseError("expected one signal JSON object up to 8192 characters")


def advise(cases: list[dict], job: str, error_code: str, as_of: datetime.datetime,
           input_size: float | None = None, *, input_ref=None, producer=None, signal=None,
           **context_and_limits) -> dict:
    """Return the advice for a current failure; see the module docstring.

    Args:
        as_of: when the question is asked; nothing after it is read.
        input_size: the size of the current input, in the unit the cases use.
        input_ref, producer: independently expected batch and upstream job aliases.
        signal: optional snapshot described in docs/casebook.md.
        context_and_limits: the current context (CONTEXT: env, job_version, target,
            schema, stage, write_state; all needed for advice) and the limits min_support,
            max_age_days, scale (DEFAULTS).

    Returns:
        {verdict: 'recommend'|'hold', action, reason, support, evidence, not_effective,
        excluded, advice_only}. Evidence is the case ids and dates of the cases used.
    """
    p = {**DEFAULTS, **{k: v for k, v in context_and_limits.items() if k in DEFAULTS}}
    unknown = set(context_and_limits) - set(DEFAULTS) - set(CONTEXT)
    if unknown:
        raise CaseError("unknown argument")
    if as_of.tzinfo is None:
        raise CaseError("as_of needs a time zone")
    if type(p["min_support"]) is not int or p["min_support"] < 2:
        raise CaseError("min_support must be at least two")
    age = _size(p["max_age_days"], "max_age_days")
    scale = _size(p["scale"], "scale")
    if age is None or scale is None or scale < 1:
        raise CaseError("need a positive age and scale of at least one")
    q = {"job": _token(job, "job"), "error_code": _token(error_code, "error_code"),
         "input_size": _size(input_size, "input_size")}
    for k in CONTEXT:
        v = context_and_limits.get(k)
        q[k] = _token(v, k) if v else None
    incomplete = None in q.values()
    excluded, by_action = _count([] if incomplete else cases, q, as_of, p)
    qualified, conflicts, short, bad = [], [], [], []
    for action, t in sorted(by_action.items()):
        if t["unresolved"] and not t["resolved"]:
            bad.append(action)
        elif t["unresolved"]:
            conflicts.append(action)
        elif len(t["resolved"]) >= p["min_support"]:
            qualified.append(action)
        else:
            short.append(action)
    if len(qualified) == 1 and not conflicts and not short:
        verdict, action, reason = "recommend", qualified[0], None
    else:
        verdict, action = "hold", None
        if incomplete:
            reason = "missing_context"
        elif len(qualified) + len(short) > 1:
            reason = "ambiguous"
        elif conflicts:
            reason = "conflicting"
        elif short:
            reason = "insufficient_samples"
        elif bad:
            reason = "ineffective"
        else:
            reason = next((r for r in PRIORITY if excluded[r]), "no_case")
    delivery = q["error_code"] == "source_missing" or action == "wait_for_delivery"
    check = None
    if q["write_state"] and q["write_state"] != "empty":
        check = "verify_writes"
    elif delivery and incomplete:
        if not input_ref or not producer or signal is None:
            check = "missing_signal"
    elif delivery:
        check = _delivery_check(q, as_of, input_ref, producer, signal)
        if not check and action and action != "wait_for_delivery":
            check = "action_mismatch"
    elif signal is not None and not incomplete:
        check = "invalid_signal"
    if check and (action or check != "missing_signal"):
        verdict, action, reason = "hold", None, check
    evidence = [{"action": a, "case_id": c["case_id"],
                 "result": result, "confirmed_at": c["confirmation"]["confirmed_at"].date().isoformat()}
                for a, counts in sorted(by_action.items())
                for result, inputs in counts.items() for c in inputs.values()]
    return {"advice_only": True, "job": q["job"], "error_code": q["error_code"],
            "as_of": as_of.isoformat(), "verdict": verdict, "action": action, "reason": reason,
            "missing": [k for k, v in q.items() if v is None],
            "delivery_check": check if delivery else None,
            "next_checks": [HOLD_TEXT[key] for key in dict.fromkeys((reason, check)) if key],
            "support": {a: {"resolved_inputs": len(t["resolved"]),
                            "unresolved_inputs": len(t["unresolved"])}
                        for a, t in sorted(by_action.items())},
            "evidence": evidence, "not_effective": bad,
            "excluded": {k: v for k, v in excluded.items() if v}}


def format_text(a: dict) -> str:
    """The advice as plain text for a person."""
    out = [f"casebook advice for {a['job']} / {a['error_code']} as of {a['as_of']}",
           "(advice for a person: nothing was run or changed)"]
    if a["verdict"] == "recommend":
        n = a["support"][a["action"]]["resolved_inputs"]
        out.append(f"recommend: {a['action']} (confirmed to fix the same input on {n} "
                   f"distinct input(s), never confirmed to fail)")
    else:
        out.append(f"hold: {HOLD_TEXT[a['reason']]}")
    if a.get("from_log"):
        out.append("from log: " + ", ".join(f"{k}={v}" for k, v in a["from_log"].items()))
    if a["missing"]:
        out.append("supply: " + " ".join("--" + k.replace("_", "-") for k in a["missing"]))
    if a["delivery_check"] and a["delivery_check"] != a["reason"]:
        out.append(HOLD_TEXT[a["delivery_check"]])
    for e in a["evidence"]:
        out.append(f"  evidence: case {e['case_id']} ({e['action']}) {e['result']} {e['confirmed_at']}")
    if a["not_effective"]:
        out.append("confirmed NOT to fix the same input: " + ", ".join(a["not_effective"]))
    if a["excluded"]:
        out.append("not used: " + ", ".join(f"{n} {r}" for r, n in a["excluded"].items()))
    return "\n".join(out)


def _append(path: str, line: dict) -> None:
    try:
        cases, problems = load(path)
    except FileNotFoundError:
        cases, problems = [], []
    if problems:
        raise CaseError("invalid casebook, run check first")
    case = next((c for c in cases if c["case_id"] == line["case_id"]), None)
    if line["type"] == "case":
        if case:
            raise CaseError("duplicate case_id")
    else:
        _match(case, _confirm(line))
    with open(path, "ab+") as f:
        if f.tell():
            f.seek(-1, 2)
            if f.read() != b"\n":
                f.write(b"\n")

        f.write((json.dumps(line, sort_keys=True) + "\n").encode())


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "Invalid arguments. See --help.\n")


def main(argv: list[str] | None = None) -> int:
    """Entry point of `python -m remediator.casebook`."""
    ap = _Parser(prog="python -m remediator.casebook", description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    adv = sub.add_parser("advise", help="advice for a current failure")
    rec = sub.add_parser("record", help="append a past failure and the action taken")
    con = sub.add_parser("confirm", help="append a person's confirmation of what the action did")
    chk = sub.add_parser("check", help="list the lines that cannot be used")
    for s in (adv, rec, con, chk):
        s.add_argument("--file", required=True)
    for s in (adv, rec):
        s.add_argument("--job", required=True)
        s.add_argument("--error-code", required=s is rec)
        for k in CONTEXT:
            s.add_argument("--" + k.replace("_", "-"))
        s.add_argument("--input-size", type=float)
    adv.add_argument("--log", help="diagnose one local attempt or - for stdin instead of --error-code")
    adv.add_argument("--input-ref", help="expected immutable partition or batch")
    adv.add_argument("--producer", help="expected upstream job alias")
    adv.add_argument("--signal", help="local JSON observation for a missing source")
    adv.add_argument("--as-of", help="ISO time with zone; default now")
    adv.add_argument("--min-support", type=int, default=DEFAULTS["min_support"])
    adv.add_argument("--max-age-days", type=float, default=DEFAULTS["max_age_days"])
    adv.add_argument("--scale", type=float, default=DEFAULTS["scale"])
    adv.add_argument("--json", action="store_true")
    rec.add_argument("--case-id", required=True)
    rec.add_argument("--action", choices=ACTIONS, required=True)
    rec.add_argument("--input-ref")
    rec.add_argument("--occurred-at", help="ISO time with zone; default now")
    rec.add_argument("--later-success", action="store_true",
                     help="the job succeeded on a later run (not evidence)")
    con.add_argument("--case-id", required=True)
    con.add_argument("--input-ref", required=True)
    con.add_argument("--reviewed", action="store_true", required=True)
    con.add_argument("--applied", action="store_true", required=True)
    con.add_argument("--same-input-result", choices=RESULTS, required=True)
    con.add_argument("--confirmed-at", help="ISO time with zone; default now")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "record":
            line = {"type": "case", "case_id": a.case_id, "job": a.job,
                    "error_code": a.error_code, "action": a.action,
                    **{k: getattr(a, k) for k in CONTEXT}, "input_ref": a.input_ref,
                    "input_size": a.input_size, "later_success": a.later_success,
                    "occurred_at": a.occurred_at or _now().isoformat()}
            _case(line)
            _append(a.file, line)
            print(f"recorded case {a.case_id} (not evidence until confirmed)")
        elif a.cmd == "confirm":
            line = {"type": "confirm", "case_id": a.case_id, "input_ref": a.input_ref,
                    "reviewed": True, "applied": True, "same_input_result": a.same_input_result,
                    "confirmed_at": a.confirmed_at or _now().isoformat()}
            _append(a.file, line)
            print(f"confirmed case {a.case_id}: {a.same_input_result}")
        else:
            cases, problems = load(a.file)
            if a.cmd == "check":
                print(f"{len(cases)} case(s), {len(problems)} unusable line(s)")
                for p in problems:
                    print(" ", p)
                return 1 if problems else 0
            if problems:
                raise CaseError("invalid casebook, run check first")
            as_of = _time(a.as_of, "as-of") if a.as_of else _now()
            if a.log is not None:
                from remediator import diagnose
                try:
                    fields = diagnose.casebook_fields(diagnose.read(a.log))
                except Exception as exc:
                    # Unexpected parser errors may contain raw log fragments.
                    message = str(exc) if isinstance(exc, diagnose.InputError) else "cannot parse log"
                    raise CaseError(message) from None
                for key, value in fields.items():
                    if getattr(a, key) not in (None, value):
                        raise CaseError("log conflicts with --" + key.replace("_", "-"))
                    setattr(a, key, value)
            if not a.error_code:
                raise CaseError("supply --error-code or --log")
            res = advise(cases, a.job, a.error_code, as_of, a.input_size,
                         input_ref=a.input_ref, producer=a.producer,
                         signal=_read_signal(a.signal) if a.signal is not None else None,
                         min_support=a.min_support, max_age_days=a.max_age_days,
                         scale=a.scale, **{k: getattr(a, k) for k in CONTEXT})
            if a.log is not None:
                res["from_log"] = fields
            print(json.dumps(res, indent=2) if a.json else format_text(res))
    except (OSError, UnicodeError):
        print("casebook: cannot access UTF-8 file", file=sys.stderr)
        return 2
    except CaseError as exc:
        print(f"casebook: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    # As in standalone diagnose, isolate import-time deployment settings.
    for name in tuple(os.environ):
        if name.startswith("REMEDIATOR_"):
            del os.environ[name]
    os.environ["REMEDIATOR_ENV_FILE"] = os.devnull
    sys.exit(main())
