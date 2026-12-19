"""Read-only partition impact analysis over an explicitly declared DAG."""
from __future__ import annotations

import argparse
import calendar
import json
import re
from collections import defaultdict
from datetime import date, timedelta
from graphlib import TopologicalSorter
from pathlib import Path
from zoneinfo import ZoneInfo


def _day(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError(f"expected business date YYYY-MM-DD, got {value!r}")
    return date.fromisoformat(value)


def _days(start, count):
    for offset in range(count):
        yield start + timedelta(days=offset)


def _validate(spec):
    fields = {"timezone", "day_start", "available_from", "as_of", "jobs"}
    if not isinstance(spec, dict) or spec.keys() != fields:
        raise ValueError(f"expected fields {sorted(fields)}")
    if not isinstance(spec["timezone"], str):
        raise ValueError("expected IANA timezone")
    ZoneInfo(spec["timezone"])
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", spec["day_start"]):
        raise ValueError("expected day_start HH:MM")
    first, last = _day(spec["available_from"]), _day(spec["as_of"])
    if first > last:
        raise ValueError("empty availability interval")
    jobs = spec["jobs"]
    if not isinstance(jobs, dict) or not jobs:
        raise ValueError("expected non-empty jobs object")
    graph = TopologicalSorter()
    for job, node in jobs.items():
        if not re.fullmatch(r"[A-Za-z0-9_./:-]+", job):
            raise ValueError(f"invalid job name {job!r}")
        if not isinstance(node, dict) or node.keys() != {"grain", "depends_on"}:
            raise ValueError(f"{job}: expected grain and depends_on")
        parents = node["depends_on"]
        grain = node["grain"]
        if (grain not in ("day", "month") or not isinstance(parents, dict)
                or (grain == "month" and not parents)):
            raise ValueError(f"{job}: invalid grain or parents")
        for parent, rule in parents.items():
            if parent not in jobs:
                raise ValueError(f"{job}: unknown parent {parent}")
            source = jobs[parent]["grain"]
            if rule == "same" and source == grain:
                continue
            if rule == "month" and (source, grain) == ("day", "month"):
                continue
            if (source == grain == "day" and isinstance(rule, dict)
                    and rule.keys() == {"rolling"} and type(rule["rolling"]) is int
                    and 1 <= rule["rolling"] <= (last - first).days + 1):
                continue
            raise ValueError(f"{parent} -> {job}: invalid mapping {rule!r}")
        graph.add(job, *parents)
    return first, last, list(graph.static_order())


def _outputs(key, rule):
    if rule == "same":
        yield key
    elif rule == "month":
        yield key[:7]
    else:
        for day in _days(_day(key), rule["rolling"]):
            yield day.isoformat()


def _inputs(key, rule):
    if rule == "same":
        yield key
        return
    if rule == "month":
        start = _day(key + "-01")
        count = calendar.monthrange(start.year, start.month)[1]
    else:
        count = rule["rolling"]
        start = _day(key) - timedelta(days=count - 1)
    for day in _days(start, count):
        yield day.isoformat()


def _unknown(error):
    return {"status": "unknown", "reason": str(error), "steps": []}


def plan(spec: dict, source: str, periods: list[str], mode: str) -> dict:
    """Union inclusive business-date intervals. Never release a partial plan."""
    try:
        return _build(spec, source, periods, mode)
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError, RecursionError) as exc:
        return _unknown(exc)


def _build(spec, source, periods, mode):
    first, last, order = _validate(spec)
    jobs = spec["jobs"]
    if source not in jobs or jobs[source]["depends_on"]:
        raise ValueError(f"expected registered daily source, got {source!r}")
    if mode not in ("corrected", "recollect") or not isinstance(periods, list) or not periods:
        raise ValueError("specify corrected or recollect and at least one period")
    changed = defaultdict(set)
    for period in periods:
        left, separator, right = period.partition("..")
        start, end = _day(left), _day(right if separator else left)
        if not first <= start <= end <= last:
            raise ValueError(f"invalid or unavailable period {period}")
        changed[source].update(d.isoformat() for d in _days(start, (end - start).days + 1))

    steps = []
    for job in order:
        parents = jobs[job]["depends_on"]
        for parent, rule in parents.items():
            for key in changed[parent]:
                changed[job].update(_outputs(key, rule))
        if job == source and mode == "corrected":
            continue
        for key in sorted(changed[job]):
            requires, causes = [], []
            for parent, rule in sorted(parents.items()):
                for part in _inputs(key, rule):
                    # Monthly parents are affected only through a full month
                    # already validated at the daily-to-monthly edge.
                    if jobs[parent]["grain"] == "day" and not first <= _day(part) <= last:
                        raise ValueError(f"{job}[{key}] needs unavailable {parent}[{part}]")
                    ref = {"job": parent, "partition": part}
                    requires.append(ref)
                    if part in changed[parent]:
                        causes.append(ref)
            steps.append({"job": job, "partition": key, "requires": requires,
                          "causes": causes, "action": "recollect" if job == source else "recompute"})
    return {"status": "planned" if steps else "no_impact", "steps": steps,
            "source": source, "mode": mode, "dates": sorted(changed[source]),
            "calendar": {k: spec[k] for k in ("timezone", "day_start", "available_from", "as_of")},
            "unaffected_jobs": sorted(job for job in jobs if not changed[job])}


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate declaration: {key}")
        result[key] = value
    return result


def load_spec(path):
    return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_unique)


def _label(ref):
    return f"{ref['job']}[{ref['partition']}]"


def describe(result):
    if result["status"] == "unknown":
        return "unknown: " + result["reason"]
    lines = [f"{result['status']} ({len(result['steps'])} steps) {result['calendar']}",
             f"{result['mode']} {result['source']}: " + ", ".join(result["dates"])]
    for index, step in enumerate(result["steps"], 1):
        path = " + ".join(map(_label, step["causes"]))
        lines.append(f"{index}. {path + ' -> ' if path else ''}{_label(step)} "
                     f"({step['action']}, {len(step['requires'])} inputs)")
    lines.append("unaffected: " + ", ".join(result["unaffected_jobs"]))
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration")
    parser.add_argument("source")
    parser.add_argument("periods", nargs="+", metavar="DATE[..DATE]")
    parser.add_argument("--mode", choices=["recollect", "corrected"], required=True)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    try:
        result = plan(load_spec(args.declaration), args.source, args.periods, args.mode)
    except (ValueError, OSError, RecursionError) as exc:
        result = _unknown(exc)
    print(json.dumps(result, sort_keys=True) if args.json else describe(result))
    return 2 if result["status"] == "unknown" else 0


if __name__ == "__main__":
    raise SystemExit(main())
