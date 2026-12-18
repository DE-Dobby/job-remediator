"""Part 2: do accepted answers name the same Spark setting and direction as our rules?

For every corpus item whose answer names a Spark setting (a `spark.*` key, a
spark-submit memory flag), read the setting and its direction from the answer by rules
(machine labels), classify the question's error text with the remediator, and compare
the setting our rule would move with the ones the answer names.

    python -m config_validation.expert_answers --corpus <dir> --out <dir>

Outputs in <dir>: items.jsonl (one line per labelled item), summary.json and
spot_check.csv (a sample to be checked by reading; spot_labels.csv, if present, holds the
checks and the summary reports the precision of the machine labels from it).

The answer's direction is a keyword read around the key. It is a heuristic: it says
"up" for a value given where the problem is a resource error, "down" next to
reduce/lower/disable words or -1/0 for a threshold. Labels are marked machine until
spot-checked.
"""
from __future__ import annotations

import argparse
import collections
import csv
import html
import json
import pathlib
import random
import re

from remediator import rules
from remediator.jobtypes.spark import JOB_TYPE
from remediator.public_eval import corpus, judge as J

# answer key (regex over the lower-cased key) -> the rule path it corresponds to
CANON = [
    (r"^spark\.(executor|yarn\.executor)\.memoryoverhead", "executor.memoryOverhead"),
    (r"^spark\.(driver|yarn\.driver)\.memoryoverhead", "driver.memoryOverhead"),
    (r"^spark\.kubernetes\.memoryoverheadfactor|^spark\.(executor|driver)\.memoryoverheadfactor",
     "executor.memoryOverhead"),
    (r"^spark\.executor\.pyspark\.memory", "conf.spark.executor.pyspark.memory"),
    (r"^spark\.executor\.memory$|^--executor-memory$", "executor.memory"),
    (r"^spark\.driver\.memory$|^--driver-memory$", "driver.memory"),
    (r"^spark\.driver\.maxresultsize", "conf.spark.driver.maxResultSize"),
    (r"^spark\.sql\.shuffle\.partitions|^spark\.default\.parallelism|^repartition",
     "conf.spark.sql.shuffle.partitions"),
    (r"^spark\.sql\.autobroadcastjointhreshold", "conf.spark.sql.autoBroadcastJoinThreshold"),
    (r"^spark\.sql\.broadcasttimeout", "conf.spark.sql.broadcastTimeout"),
    (r"^spark\.kryoserializer\.buffer", "conf.spark.kryoserializer.buffer.max"),
    (r"^spark\.network\.timeout|^spark\.executor\.heartbeatinterval", "conf.spark.network.timeout"),
    (r"^spark\.shuffle\.io\.(maxretries|retrywait)", "conf.spark.shuffle.io.maxRetries"),
    (r"^spark\.hadoop\.fs\.s3a\.connection\.maximum", "conf.spark.hadoop.fs.s3a.connection.maximum"),
    (r"^spark\.sql\.execution\.arrow\.maxrecordsperbatch|^spark\.sql\.execution\.arrow\.maxbytesperbatch",
     "conf.spark.sql.execution.arrow.maxBytesPerBatch"),
    (r"^--num-executors$|^spark\.executor\.instances", "executor.instances"),
    (r"^--executor-cores$|^spark\.executor\.cores", "executor.cores"),
]
KEY = re.compile(r"(?<![\w.])(spark\.[A-Za-z0-9_.]+[A-Za-z0-9_]|--executor-memory|--driver-memory|"
                 r"--num-executors|--executor-cores|\.repartition\()", re.I)
UP = re.compile(r"\b(increas\w*|rais\w*|bump\w*|higher|larger|bigger|more|upping|boost\w*|"
                r"enlarg\w*|grow)\b", re.I)
DOWN = re.compile(r"\b(decreas\w*|reduc\w*|lower\w*|smaller|less|fewer|disabl\w*|turn(?:ed)? off|"
                  r"shrink\w*)\b", re.I)
VALUE = re.compile(r"[\s=:\"',(]+\"?'?(-?\d+(?:\.\d+)?\s*[kmgt]?b?)\b", re.I)
SIGNAL = re.compile(r"OutOfMemory|out of memory|\bOOM\b|java heap space|GC overhead|exceed|"
                    r"memory limit|killed|maxResultSize|futures timed out|timed? ?out|"
                    r"Size exceeds|executor lost|lost executor|spill|too large|too big|"
                    r"fail(?:s|ed|ing)? (?:with|due)|ExecutorLostFailure|MetadataFetchFailed|"
                    r"FetchFailed|Kryo", re.I)
RESOURCE_CODES = {"heap", "driver", "jvm_overhead", "python_mem", "skew_partition", "disk_space",
                  "serializer_buffer", "broadcast_timeout", "s3_throttle", "shuffle_fetch",
                  "executor_lost"}


def canon(key: str) -> str | None:
    k = key.lower().rstrip("(")
    if k == ".repartition":
        k = "repartition"
    return next((to for rx, to in CANON if re.search(rx, k)), None)


def named_settings(answer: str) -> list[dict]:
    """Settings an answer names: canonical path (or the raw key), direction, value."""
    out, seen = [], set()
    for m in KEY.finditer(answer):
        raw = m.group(1).lower()
        path = canon(raw) or raw.rstrip("(")
        if path in seen:
            continue
        seen.add(path)
        before = answer[max(0, m.start() - 90): m.start()]
        after = answer[m.end(): m.end() + 90]
        val = VALUE.match(after)
        value = val.group(1).replace(" ", "") if val else None
        d = None
        near = before[-70:] + " " + after[:60]
        down_c, up_c = DOWN.search(near), UP.search(near)
        if down_c and not up_c:
            d = "down"
        elif up_c and not down_c:
            d = "up"
        elif down_c and up_c:
            d = "down" if down_c.start() < up_c.start() else "up"
        if value in ("-1", "0") and "threshold" in raw:
            d = "down"
        if d is None and value is not None:
            d = "up" if path.startswith(("executor.", "driver.", "conf.spark.sql.shuffle",
                                         "conf.spark.driver", "conf.spark.executor",
                                         "conf.spark.kryo", "conf.spark.network",
                                         "conf.spark.sql.broadcastTimeout")) else "set"
        out.append({"key": raw, "path": path, "known": canon(raw) is not None,
                    "direction": d or "unspecified", "value": value})
    return out


def our_choice(error_text: str) -> dict:
    """The setting our first applicable rule would move for this error text, and the
    direction: {error_code, mode, action, path, direction, rules: [all adjust paths]}."""
    ev = J.evidence(error_text)
    cls = JOB_TYPE.classify(ev)
    code = cls["error_code"]
    rs = J.ruleset()
    mine = [r for r in rs["rules"] if r["error_code"] == code
            and (r.get("action") or "adjust") == "adjust"]
    sug = rules.choose(code, rs["retryable"].get(code), [r for r in rs["rules"]
                       if r["error_code"] == code], ev["config"], cls["failure_mode"],
                       JOB_TYPE.current_value, getattr(JOB_TYPE, "default_value", None))
    return {"error_code": code, "mode": cls["failure_mode"], "action": sug["action"],
            "path": sug.get("suggest_path"), "direction": sug.get("direction"),
            "rule_paths": sorted({(r["target_path"], r["direction"]) for r in mine})}


def analyse(corpus_dir: str) -> list[dict]:
    out = []
    for fn in sorted(pathlib.Path(corpus_dir).glob("*.jsonl")):
        for line in open(fn, encoding="utf-8"):
            d = json.loads(line)
            if d["source"] != "stackoverflow":
                continue        # JIRA and GitHub name a key in passing; only an accepted
                                # answer is "the expert's answer to this error"
            ans = html.unescape(re.sub(r"<[^>]+>", " ", d["answer_html"]))
            body = html.unescape(re.sub(r"<[^>]+>", " ", d["body_html"]))
            err = d["title"] + "\n" + body
            if not SIGNAL.search(err):
                continue        # a how-to or tuning question, not a failure
            named = named_settings(ans)
            if not any(n["known"] for n in named):
                continue
            ours = our_choice(err[:6000])
            ctype, _ = corpus.label(f"{err} {ans}")           # the cause type the text states
            ours["cause_type"] = ctype
            ours["cause_rules"] = sorted({(r["target_path"], r["direction"])
                                          for r in J.ruleset()["rules"]
                                          if r["error_code"] == ctype
                                          and (r.get("action") or "adjust") == "adjust"})
            out.append({"id": d["id"], "source": d["source"].split("-")[0]
                        if d["source"].startswith(("jira", "github")) else d["source"],
                        "url": d["url"], "named": named, "ours": ours,
                        "question": d.get("title", "")[:140]})
    return out


def compare(item: dict) -> dict:
    """Agreement of one item: our rule's setting against the answer's named settings."""
    ours, named = item["ours"], item["named"]
    if ours["action"] != "adjust" or not ours["path"]:
        return {"verdict": "no_adjust", "why": f"ours: {ours['action']} ({ours['error_code']})"}
    same = [n for n in named if n["path"] == ours["path"]]
    if same:
        n = same[0]
        if n["direction"] in ("unspecified", "set"):
            return {"verdict": "same_knob", "why": "same setting, direction not stated"}
        return {"verdict": "agree" if n["direction"] == ours["direction"] else "wrong_direction",
                "why": f"answer {n['direction']}, ours {ours['direction']}"}
    # the setting is another one our rules for that error type could move
    other = [n for n in named if any(n["path"] == p for p, _ in ours["rule_paths"])]
    if other:
        return {"verdict": "other_rule_knob", "why": f"answer {other[0]['path']}"}
    return {"verdict": "different_knob", "why": f"answer {[n['path'] for n in named][:3]}"}


def compare_by_cause(item: dict) -> dict:
    """The same comparison for the cause type the text states (not what our classifier made of
    the error text): does our rule for that type move a setting the answer names?"""
    ours, named = item["ours"], item["named"]
    paths = ours["cause_rules"]
    if not ours["cause_type"]:
        return {"verdict": "no_cause_label", "type": None}
    if not paths:
        return {"verdict": "type_has_no_adjust", "type": ours["cause_type"]}
    first = paths[0]
    for p, d in paths:
        for n in named:
            if n["path"] == p:
                dd = n["direction"]
                if dd in ("unspecified", "set"):
                    return {"verdict": "same_knob", "type": ours["cause_type"], "knob": p}
                return {"verdict": "agree" if dd == d else "wrong_direction",
                        "type": ours["cause_type"], "knob": p}
    return {"verdict": "different_knob", "type": ours["cause_type"],
            "ours": [p for p, _ in paths][:2], "answer": [n["path"] for n in named if n["known"]][:3]}


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    items = analyse(a.corpus)
    for it in items:
        it["compare"] = compare(it)
        it["compare_cause"] = compare_by_cause(it)
    with open(out / "items.jsonl", "w") as f:
        for it in items:
            f.write(json.dumps(it) + "\n")
    # per error type of ours: the verdicts, on items our classifier calls a resource error
    by = collections.defaultdict(collections.Counter)
    gaps = collections.Counter()
    dis = collections.defaultdict(collections.Counter)
    for it in items:
        c, v = it["ours"]["error_code"], it["compare"]["verdict"]
        by[c][v] += 1
        if v in ("different_knob", "wrong_direction", "other_rule_knob"):
            dis[c][(it["ours"]["path"], it["compare"]["why"])] += 1
        if v == "no_adjust":
            gaps[tuple(sorted({n["path"] for n in it["named"] if n["known"]}))] += 1
    bycause = collections.defaultdict(collections.Counter)
    dis_c = collections.defaultdict(collections.Counter)
    for it in items:
        c = it["compare_cause"]
        bycause[c.get("type") or "-"][c["verdict"]] += 1
        if c["verdict"] in ("different_knob", "wrong_direction"):
            dis_c[c["type"]][(tuple(c.get("ours") or [c.get("knob")]), tuple(c.get("answer") or []))] += 1
    summary = {"by_cause_type": {k: dict(v) for k, v in bycause.items()},
               "disagreements_by_cause": {k: [(list(a), list(b), n) for (a, b), n in v.most_common(6)]
                                          for k, v in dis_c.items()},
               "items": len(items), "by_error_type": {k: dict(v) for k, v in by.items()},
               "top_disagreements": {k: [(list(w), n) for w, n in v.most_common(6)]
                                     for k, v in dis.items()},
               "answers_where_ours_has_no_adjust": [(list(k), n) for k, n in gaps.most_common(15)]}
    spot = out / "spot_labels.csv"
    if spot.exists():
        rows = list(csv.DictReader(open(spot)))
        inc = [r for r in rows if r["included"] == "1"]
        summary["spot_check"] = {
            "items_read": len(rows), "not_a_fix_recommendation": len(rows) - len(inc),
            "included": len(inc),
            "our_rule_agrees": sum(r["our_rule_agrees"] == "1" for r in inc),
            "machine_label_right": sum(r["machine_correct"] == "1" for r in inc)}
    (out / "summary.json").write_text(json.dumps(summary, indent=1))
    rnd = random.Random(7)
    sample = rnd.sample(items, min(60, len(items)))
    with open(out / "spot_check.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "url", "named", "ours", "verdict"])
        for it in sample:
            w.writerow([it["id"], it["url"], json.dumps([(n["path"], n["direction"], n["value"])
                        for n in it["named"]]), json.dumps(it["ours"]["path"]),
                        it["compare"]["verdict"]])
    print(json.dumps(summary, indent=1)[:3000])


if __name__ == "__main__":
    main()
