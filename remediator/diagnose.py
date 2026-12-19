"""Read one failed attempt offline. Only closed labels and typed measurements leave here."""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

from remediator import demo, rules
from remediator.jobtypes import airflow_task, tasklog
from remediator.jobtypes.spark import JOB_TYPE, airflow_log
from remediator.redact import redact

MAX_BYTES = 2 * 1024 * 1024
MAX_LINES = 20000
MAX_LINE = 8192
CAUTION = ("Re-run safety is unknown. Check committed and partial writes and duplicate "
           "protection for every output. Nothing was run or stored.")

# The task classifier groups missing columns with other database objects. Keep
# the distinction here for troubleshooting only, without changing any policy.
MARKERS = {
    "missing column": r'UndefinedColumn|UNRESOLVED_COLUMN|no such column|unknown column|'
                      r'column [^\n]{1,128} does not exist',
    "type mismatch": r'DatatypeMismatch|DATATYPE_MISMATCH|type mismatch|invalid input syntax '
                     r'for type|is of type .{1,80} but expression is of type|CAST_INVALID_INPUT',
    "driver command": r'\bspark-submit\b',
    "missing file": r'FileNotFoundError|No such file or directory|PATH_NOT_FOUND',
    "missing partition": r'partition (?:not found|missing|does not exist)|missing partition',
    "connection dropped": r'connection reset|ConnectionResetError|BrokenPipeError|'
                          + "|".join(map(re.escape, airflow_task.DB_LOST)),
    "write operation": r'\b(?:INSERT INTO|MERGE INTO|COPY INTO|writing to|stage=load)\b',
    "input read": r'\b(?:reading from|stage=ingest|stage=extract)\b',
    "JVM memory error": r'OutOfMemoryError|Java heap space|GC overhead limit exceeded',
    "connection refused": r'ConnectionRefusedError|Connection refused',
    "import error": r'ModuleNotFoundError|ImportError|no module named',
    "exception chain": r'Caused by:|During handling of the above exception|direct cause of',
    "access denied": r'PermissionError|permission denied|AccessDenied',
}
PATTERNS = {name: re.compile(pattern, re.I) for name, pattern in MARKERS.items()}
CHECKS = {
    "source_missing": "Check the resolved path or object, date and time zone, access and "
                      "upstream manifest. Absence alone does not prove late delivery.",
    "column_missing": "Compare the projected columns, aliases and source schema with the last success.",
    "type_mismatch": "Compare source and target types. Inspect failing casts and new input formats.",
    "connection_lost": "Reconcile destination rows by batch key and check transaction status. "
                       "A lost acknowledgement can hide a commit and a repeat can duplicate rows.",
    "permission_denied": "Verify the task identity and its access to the named resource.",
    "dependency_missing": "Compare the runtime image and installed dependencies with the last success.",
    "http_server_error": "Check service health and trace the request at the receiving end.",
    "service_unreachable": "Check the endpoint, listener and service availability.",
    "heap": "Compare input size, skew and partition counts before changing memory.",
    "driver": "Check driver memory, broadcast sizes and results collected on the driver.",
    "unknown": "Find the first failing operation and its exception chain in the original log.",
}

# Require complete values. In particular, never take a numeric prefix of a
# credential, a decimal or a count reported in an unsupported unit.
METRIC = re.compile(
    r"(?<![\w.-])(input[ _]?(?:rows|bytes|size)|spark\.sql\.shuffle\.partitions|"
    r"spark\.(?:driver|executor)\.memory|--(?:driver|executor)-memory)"
    r"(?:\s*[=:]\s*|\s+)([0-9]{1,18})(?:[ \t]*(bytes|rows|[kmgt]i?b|b|[kmgt]))?"
    r"(?=$|[\s;,])", re.I | re.ASCII)


def measurements(lines: list[str]) -> dict:
    seen = {}
    for line in lines:
        for key, value, unit in METRIC.findall(line):
            key = key.lower().replace(" ", "_")
            if key.startswith("--"):
                key = "spark." + key[2:].replace("-", ".")
            if key.startswith("input"):
                key = "input_" + key.replace("_", "")[5:]
                if key == "input_rows":
                    if unit.lower() not in ("", "rows"):
                        continue
                    unit = "rows"
                else:
                    if not unit and key == "input_bytes":
                        unit = "bytes"
                    if unit.lower() in ("bytes", "b"):
                        unit = "bytes"
                    if unit != "bytes" and not unit.lower().endswith("b"):
                        continue
                    key = "input_size"
            elif key.endswith("partitions"):
                if unit:
                    continue
                unit = "partitions"
            elif unit.lower() not in ("k", "m", "g", "t"):
                continue
            seen.setdefault(key, set()).add((int(value), unit))
    # A repeated metric may refer to different stages. Do not choose a stage or sum.
    return {key: [{"value": n, "unit": u} for n, u in sorted(values)[:2]]
            for key, values in seen.items()}


def analyze(data: bytes) -> dict:
    text = data.decode("utf-8", "replace")
    if text.count("\n") > MAX_LINES:
        raise InputError("Log exceeds 20,000 lines. Supply an excerpt.")
    lines = text.splitlines()
    if not any(line.strip() for line in lines):
        raise InputError("Empty log.")
    if len(lines) > MAX_LINES or any(len(line) > MAX_LINE for line in lines):
        raise InputError("Log exceeds 20,000 lines or 8,192 characters per line. Supply an excerpt.")
    lines = [redact(tasklog.scrub(line)) for line in lines]
    records = [{"event": line, "logger": "stdout"} for line in lines]
    ev = airflow_log.evidence(records, "offline", offline=True)
    cls = JOB_TYPE.classify(ev)
    # A non-resource mode can be a user-defined class or an arbitrary bracketed
    # word. It is neither a safe label nor a reason to skip the task classifier.
    if cls["error_code"] in ("unknown", "non_resource"):
        cls = airflow_task.classify({"task": ev["plain"]})
    code, mode = cls["error_code"], cls["failure_mode"]
    observed = {name: i for name, pat in PATTERNS.items()
                if (i := next((n for n, line in enumerate(lines, 1) if pat.search(line)), None))}
    status = airflow_task.http_status(lines)
    if status:
        observed[f"HTTP {status[0]}"] = lines.index(status[1]) + 1
    stage = "unknown"
    if "write operation" in observed:
        stage = "load"
    elif "input read" in observed:
        stage = "ingestion"
    elif "driver command" in observed and "JVM memory error" in observed:
        stage = "Spark execution"
    if "missing column" in observed or "type mismatch" in observed:
        if stage == "unknown":
            stage = "SQL transformation or binding"
        if code in ("unknown", "source_missing", "data_format"):
            code = "column_missing" if "missing column" in observed else "type_mismatch"
    elif "missing partition" in observed or "missing file" in observed:
        if code == "unknown":
            code = "source_missing"
        if stage == "unknown" and "missing partition" in observed:
            stage = "partition lookup"
    if code == "unknown" and "connection dropped" in observed:
        code = "connection_lost"
    if code != cls["error_code"]:
        mode = None
    checks = [CHECKS.get(code, "Check the failing operation and its dependencies against the last success.")]
    if "connection dropped" in observed and code != "connection_lost":
        checks.insert(0, CHECKS["connection_lost"])
    issues = observed.keys() - {"driver command", "write operation", "input read"}
    multiple = len(issues) > 1 or len(ev["log"].get("exceptions", [])) > 1
    if "exception chain" in observed or multiple:
        checks.insert(0, "Several exceptions may be related. Trace their order before assigning a cause.")
    if code in ("driver", "heap", "python_mem", "shuffle_fetch", "broadcast_timeout"):
        seed, _ = demo.load()
        suggestion = rules.choose(code, seed["retryable"].get(code),
                                  [r for r in seed["rules"] if r["error_code"] == code],
                                  ev["config"], mode, JOB_TYPE.current_value)
        if suggestion["action"] == rules.ADJUST:
            checks.append(f"Inspect the setting named by the bundled rule: {suggestion['suggest_path']}.")
    return {"error_code": code, "failure_mode": mode, "stage": stage,
            "multiple": multiple, "evidence": observed, "measurements": measurements(lines), "checks": checks}


class InputError(ValueError):
    pass


def read(path: str) -> dict:
    if path == "-":
        data = sys.stdin.buffer.read(MAX_BYTES + 1)
    else:
        with Path(path).open("rb") as handle:
            data = handle.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise InputError("Log exceeds 2 MiB. Supply an excerpt.")
    return analyze(data)


def casebook_fields(report: dict) -> dict:
    """Transfer only unambiguous labels from a freshly analyzed attempt."""
    markers = set(report["evidence"])
    issues = markers - {"input read", "write operation", "driver command"}
    expected = {"missing file": "source_missing", "missing partition": "source_missing",
                "missing column": "column_missing", "type mismatch": "type_mismatch",
                "connection dropped": "connection_lost"}
    if (len(issues) != 1 or expected.get(next(iter(issues))) != report["error_code"]
            or {"input read", "write operation"} <= markers
            or report["multiple"]):
        raise InputError("Ambiguous or unsupported log. Verify --error-code and --stage manually.")
    fields = {"error_code": report["error_code"]}
    if "input read" in markers:
        fields["stage"] = "collect"
    elif "write operation" in markers:
        fields["stage"] = "load"
    return fields


def compare(before: dict, after: dict) -> dict:
    old, new = before["measurements"], after["measurements"]
    changes = {}
    for key in sorted(old.keys() | new.keys()):
        a, b = old.get(key), new.get(key)
        if not a or not b:
            status = "missing value"
        elif len(a) != 1 or len(b) != 1:
            status = "multiple values"
        elif a[0]["unit"] != b[0]["unit"]:
            status = "different units"
        else:
            status = "unchanged" if a == b else "changed"
        changes[key] = status
    return changes


def show(report: dict) -> None:
    failed = report["failed"]
    print("Possible failure:", " / ".join(filter(None, (failed["error_code"], failed["failure_mode"]))))
    print("Possible stage:", failed["stage"])
    for key in ("previous", "failed"):
        if key not in report:
            continue
        item = report[key]
        print(key.capitalize(), "signals:", ", ".join(
            f"{name} (line {n})" for name, n in item["evidence"].items()) or "no named marker")

    def display(item, name):
        values = item["measurements"].get(name, [])
        return ", ".join(f"{v['value']} {v['unit']}" for v in values) or "unreported"

    if "comparison" in report:
        print("Seen only in failed log:", ", ".join(report["new_signals"]) or "no new marker")
        print("Previous -> failed" if report["comparison"] else "No comparable measurements.")
        for name, status in report["comparison"].items():
            print(f"  {name}  {display(report['previous'], name)} -> {display(failed, name)} ({status})")
    else:
        for name in failed["measurements"]:
            print(" ", name, display(failed, name))
    for check in failed["checks"]:
        print("Check:", check)
    print(CAUTION)


def register(sub) -> None:
    parser = sub.add_parser("diagnose", help="inspect a failed log offline without taking action")
    parser.add_argument("log", help="failed log file or - for stdin")
    parser.add_argument("--compare", help="previous successful log file or - for stdin")
    parser.add_argument("--json", action="store_true")


def run(args) -> int:
    try:
        if args.log == args.compare == "-":
            raise InputError("Only one log can use stdin.")
        report = {"failed": read(args.log), "rerun": CAUTION}
        if args.compare is not None:
            previous = read(args.compare)
            report["previous"] = {k: previous[k] for k in ("evidence", "measurements")}
            report["comparison"] = compare(previous, report["failed"])
            report["new_signals"] = sorted(report["failed"]["evidence"].keys()
                                           - previous["evidence"].keys())
    except Exception as exc:
        # Parser and OS exceptions can contain credentials, paths or log fragments.
        message = str(exc) if isinstance(exc, InputError) else "Cannot read or parse the log."
        print(json.dumps({"error": message}) if args.json else message, file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        show(report)
    return 0
