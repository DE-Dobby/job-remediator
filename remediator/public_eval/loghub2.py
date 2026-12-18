"""Loghub-2.0 (Zenodo 8275861): real system logs with a template per line, no failure label.

Question it answers: of the warnings and errors that Hadoop, Spark and ZooKeeper really
write, how many does the classifier recognise, and what is the rest? There is no ground
truth for the cause here, so the numbers are coverage (the `unknown` rate), not accuracy;
a line is judged alone, as the first line of an error text, which is the hardest case for
a classifier that reads whole logs. The templates the classifier does not know, most
frequent first, are the list of candidate patterns to look at.

Held-out: the split is by template (a stable hash of the template id), so a template that
was used to look at gaps on dev never shows up in final.
"""
from __future__ import annotations

import collections
import csv
import os
import re
import zlib

from remediator.public_eval import evaluate, judge

SYSTEMS = ("Hadoop", "Spark", "Zookeeper", "HDFS")
LEVEL = re.compile(r"\b(INFO|WARN|WARNING|ERROR|FATAL|DEBUG|TRACE)\b")
SEVERE = ("WARN", "WARNING", "ERROR", "FATAL")


def _in_split(event_id: str, split: str) -> bool:
    final = zlib.crc32(event_id.encode()) % 100 < 35
    return final if split == "final" else not final


def _lines(path: str, system: str):
    base = os.path.join(path, system, system)
    log = os.path.join(base, f"{system}_full.log")
    st = os.path.join(base, f"{system}_full.log_structured.csv")
    tp = os.path.join(base, f"{system}_full.log_templates.csv")
    if not (os.path.exists(log) and os.path.exists(st)):
        return None
    return _rows(log, st, tp)


def _rows(log: str, st: str, tp: str):
    templates = {}
    with open(tp, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            templates[r["EventId"]] = r["EventTemplate"]
    with open(log, encoding="utf-8", errors="replace") as raw, \
            open(st, encoding="utf-8", errors="replace", newline="") as sf:
        for line, row in zip(raw, csv.DictReader(sf)):
            yield line.rstrip("\n"), row["EventId"], templates.get(row["EventId"], "")


def system_report(path: str, system: str, split: str, top: int = 12) -> dict | None:
    lines = _lines(path, system)
    if lines is None:
        return None
    total = severe = 0
    per = collections.Counter()                  # event id -> occurrences of its severe lines
    sample: dict[str, str] = {}
    tmpl: dict[str, str] = {}
    for line, eid, template in lines:
        if not _in_split(eid, split):
            continue
        total += 1
        m = LEVEL.search(line)
        if not m or m.group(1) not in SEVERE:
            continue
        severe += 1
        per[eid] += 1
        sample.setdefault(eid, line)
        tmpl[eid] = template
    types = collections.Counter()
    unknown = collections.Counter()
    allow = 0
    for eid, n in per.items():
        j = judge.judge(sample[eid])
        types[j["error_code"]] += n
        allow += n if j["allow"] else 0
        if j["error_code"] == "unknown":
            unknown[eid] = n
    known = severe - types["unknown"]
    return {
        "lines": total, "warn_or_error_lines": severe, "templates": len(per),
        "recognised_lines": evaluate.share(known, severe),
        "recognised_templates": evaluate.share(len(per) - len(unknown), len(per)),
        "rules_would_rerun_lines": evaluate.share(allow, severe),
        "by_type": dict(types.most_common()),
        "top_unknown_templates": [{"n": n, "template": tmpl[e]} for e, n in unknown.most_common(top)],
    }


def report(path: str, split: str = "dev") -> dict:
    out = {}
    for s in SYSTEMS:
        r = system_report(path, s, split)
        if r:
            out[s] = r
    return {"systems": out}


def render(rep: dict) -> str:
    L = []
    for s, r in rep["systems"].items():
        a, b, c = r["recognised_lines"], r["recognised_templates"], r["rules_would_rerun_lines"]
        L += [f"{s}: {r['lines']} lines, {r['warn_or_error_lines']} WARN/ERROR lines, "
              f"{r['templates']} templates",
              f"  recognised (not unknown): lines {a['p']} ({a['k']}/{a['n']}), "
              f"templates {b['p']} ({b['k']}/{b['n']})",
              f"  rules would re-run: {c['p']} ({c['k']}/{c['n']})",
              f"  by type: {r['by_type']}", "  most frequent unknown templates:"]
        L += [f"    {t['n']:>6}  {t['template'][:120]}" for t in r["top_unknown_templates"]]
        L.append("")
    return "\n".join(L)
