"""Openly published error reports (Stack Overflow, Apache JIRA, GitHub issues) as a
labelled corpus for the classifier.

    items     remediator.public_eval.collect writes one JSON line per item
    label     the CAUSE (the accepted answer, the resolution, the issue's explanation) is
              read by explicit keyword rules into an error type and whether a plain
              re-run would have helped; the ERROR (the stack trace) is classified by the
              remediator. The two are read from different text, so agreement means
              something; but the labels are machine-made, by rules written by the same
              author as the classifier, and are marked so. Spot checks are in the report.
    split     time order: the last 25% of each source by creation date is `final`.

Only identifiers of types and short keyword rules live here. The collected text stays in
the data directory.
"""
from __future__ import annotations

import collections
import html
import json
import os
import re

from remediator.public_eval import evaluate
from remediator.public_eval import judge as J

# (type, rerun, regex over the lower-cased cause text). The first rule that matches
# labels the item. 'with_change' means a plain re-run fails again until a setting moves.
CAUSE_RULES = (
    ("python_mem", "with_change", r"pyspark\.memory|python worker.{0,40}memory|(?<!out of )(?<!outof)\bmemoryerror"),
    ("jvm_overhead", "with_change", r"memoryoverhead|container killed by yarn for exceeding memory|oomkilled"),
    ("driver", "with_change", r"spark\.driver\.memory|--driver-memory|maxresultsize|driver (?:ran )?out of memory"),
    ("skew_partition", "with_change", r"shuffle\.partitions|data skew|skewed|salting|repartition.{0,40}(?:oom|memory|skew)"),
    ("heap", "with_change", r"spark\.executor\.memory|--executor-memory|java heap space|gc overhead limit|increase (?:the )?(?:executor )?memory"),
    ("serializer_buffer", "with_change", r"kryoserializer\.buffer|kryo.{0,30}buffer overflow"),
    ("disk_space", "with_change", r"no space left on device|spark\.local\.dir|disk (?:is )?full|not enough space"),
    ("dependency_missing", "no", r"re-?build .{0,40}librar|classnotfound|noclassdeffound|nosuchmethod|modulenotfounderror|no module named|missing (?:the )?jar|--packages|--jars|version mismatch|incompatible (?:version|jar)|add (?:the )?(?:dependency|jar)|pip install"),
    ("data_format", "no", r"schema mismatch|corrupt(?:ed)? (?:file|parquet)|not a parquet file|cannot merge schema|parquet column cannot be converted|mergeschema"),
    ("source_missing", "depends", r"path does not exist|file does not exist|input path does not exist|no such file or directory"),
    ("auth_expired", "as_is", r"expired token|token (?:has )?expired|credentials? (?:have |has )?expired|notauthorized|accessdenied|access denied|unauthorized|forbidden"),
    ("s3_slowdown", "as_is", r"slow ?down|throttl|rate limit|too many requests"),
    ("network_transient", "as_is", r"unknownhost|connection reset|connection refused|network (?:issue|glitch|error|partition)|temporar(?:y|ily) unavailable|transient (?:error|failure|network)"),
    ("commit_conflict", "as_is", r"commitfailed|concurrent (?:write|commit)s?|optimistic concurrency|conflicting (?:files|commit)"),
    ("pod_evicted", "as_is", r"evicted|preempt|spot instance|node (?:was )?(?:lost|terminated)"),
    ("pod_unschedulable", "no", r"unschedulable|insufficient (?:cpu|memory)|imagepullbackoff|errimagepull"),
    ("quota_exceeded", "as_is", r"exceeded quota|resourcequota"),
    ("non_resource", "no", r"analysisexception|cannot resolve|column .{0,40}not found|table or view not found|syntax error|parse error|mismatched input|typo in|wrong (?:path|name|type)|the problem is (?:that )?your|incorrect (?:syntax|usage|query)|data ?type mismatch|cannot (?:merge|convert) type|not supported"),
)
_CODE = re.compile(r"<pre[^>]*>(?:<code[^>]*>)?(.*?)(?:</code>)?</pre>", re.S)
_TAG = re.compile(r"<[^>]+>")
_ERRLINE = re.compile(r"Exception|Error|Traceback|ERROR|FATAL|Caused by|OOM|killed", re.I)
_FENCE = re.compile(r"```[a-z]*\n(.*?)```", re.S)


def _text(h: str) -> str:
    return html.unescape(_TAG.sub(" ", _CODE.sub(" ", h or "")))


def items(path: str) -> list[dict]:
    """Read the collected files into items: {id, source, created, error, cause}. An item
    with no error-looking code block is dropped (counted by the caller). Duplicate ids
    are read once."""
    out, seen = [], set()
    for fn in sorted(os.listdir(path)):
        if not fn.endswith(".jsonl"):
            continue
        with open(os.path.join(path, fn), encoding="utf-8") as f:
            for line in f:
                d = json.loads(line)
                if d["id"] in seen:
                    continue
                seen.add(d["id"])
                if d["source"] == "stackoverflow":
                    blocks = [html.unescape(_TAG.sub("", b)) for b in _CODE.findall(d["body_html"])]
                    err, cause = "\n".join(blocks), _text(d["answer_html"]) + " " + " ".join(
                        html.unescape(_TAG.sub("", b)) for b in _CODE.findall(d["answer_html"]))
                    when = d["created"]
                elif d["source"].startswith("jira"):
                    err = d["description"]
                    cause = " ".join([d["title"], *d["comments"]]) + " " + (d["resolution"] or "")
                    when = d["created"]
                else:
                    err = "\n".join(_FENCE.findall(d["body"]))
                    cause = d["title"] + " " + _FENCE.sub(" ", d["body"])
                    when = d["created"]
                lines = [l for l in err.splitlines() if _ERRLINE.search(l)]
                if not lines:
                    continue
                out.append({"id": d["id"], "source": d["source"].split("-")[0] if
                            d["source"].startswith(("jira", "github")) else d["source"],
                            "created": str(when), "error": "\n".join(lines)[:6000],
                            "cause": cause[:6000]})
    return out


def label(cause: str) -> tuple[str | None, str]:
    """(error type, rerun) the cause text states, or (None, 'unknown') when no rule fires."""
    low = cause.lower()
    for typ, rerun, rx in CAUSE_RULES:
        if re.search(rx, low):
            return typ, rerun
    return None, "unknown"


def _split(rows: list[dict], which: str) -> list[dict]:
    by = collections.defaultdict(list)
    for r in rows:
        by[r["source"]].append(r)
    out = []
    for src, rs in by.items():
        rs.sort(key=lambda r: r["created"])
        cut = int(len(rs) * 0.75)
        out += rs[cut:] if which == "final" else rs[:cut]
    return out


def report(path: str, split: str = "dev") -> dict:
    """Per source: how many items, how many labelled by the rules, and for those the
    classifier's precision per type, recall per label type, unknown rate and whether the
    action the rules choose matches the cause's 'would a plain re-run help'."""
    all_items = items(path)
    rows = _split(all_items, split)
    out = {"items_total": len(all_items), "items_in_split": len(rows), "sources": {}}
    for src in sorted({r["source"] for r in rows}):
        rs = [r for r in rows if r["source"] == src]
        lab = []
        for r in rs:
            typ, rerun = label(r["cause"])
            j = J.judge(r["error"])
            lab.append({**r, "label": typ, "rerun": rerun, **j})
        mapped = [r for r in lab if r["label"]]
        called = collections.Counter(r["error_code"] for r in mapped)
        per_type = {}
        for t in sorted(set(called) | {r["label"] for r in mapped}):
            tp = sum(r["error_code"] == t and r["label"] == t for r in mapped)
            per_type[t] = {"called": called[t], "labelled": sum(r["label"] == t for r in mapped),
                           "precision": evaluate.share(tp, called[t]),
                           "recall": evaluate.share(tp, sum(r["label"] == t for r in mapped))}
        # does the rules' action agree with whether a plain re-run helps?
        firm = [r for r in mapped if r["rerun"] in ("as_is", "with_change", "no")]
        agree = sum((r["action"] in ("retry", "retry_after")) == (r["rerun"] == "as_is")
                    and (r["action"] != "adjust" or r["rerun"] == "with_change") for r in firm)
        unsafe = [r for r in firm if r["action"] in ("retry", "retry_after") and r["rerun"] != "as_is"]
        out["sources"][src] = {
            "items": len(rs), "labelled_by_rules": evaluate.share(len(mapped), len(rs)),
            "unknown_rate_on_labelled": evaluate.share(sum(r["error_code"] == "unknown" for r in mapped), len(mapped)),
            "exact_type": evaluate.share(sum(r["error_code"] == r["label"] for r in mapped), len(mapped)),
            "per_type": per_type,
            "action_matches_rerun_label": evaluate.share(agree, len(firm)),
            "blind_retry_where_label_says_no_or_change": evaluate.share(len(unsafe), len(firm)),
            "label_source": "machine rules over the answer/resolution text; no human"}
    return out


def render(r: dict, fmt) -> str:
    L = [f"corpus: {r['items_total']} items with an error text; split {r['split']}: {r['items_in_split']}"]
    for src, v in r["sources"].items():
        L += ["", f"{src} ({v['items']} items; labels: {v['label_source']})",
              f"  labelled by the rules   {fmt(v['labelled_by_rules'])}",
              f"  exact type              {fmt(v['exact_type'])}",
              f"  unknown on labelled     {fmt(v['unknown_rate_on_labelled'])}",
              f"  action agrees with 'would a plain re-run help' {fmt(v['action_matches_rerun_label'])}",
              f"  blind retry where the label says no or a change is needed "
              f"{fmt(v['blind_retry_where_label_says_no_or_change'])}"]
        for t, x in v["per_type"].items():
            L.append(f"  type {t:<20} labelled {x['labelled']:>4} called {x['called']:>4}  "
                     f"precision {fmt(x['precision'])}  recall {fmt(x['recall'])}")
    return "\n".join(L)
