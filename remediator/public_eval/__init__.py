"""`remediator eval public`: how good is the rules' judgment on public failure traces.

    remediator eval public --dataset loghub-hadoop --path DIR [--split dev|final] [--json]
    remediator eval public --dataset philly --path DIR
    remediator eval public --dataset google-2011 --path DIR [--sample N]

docs/evaluation.md says where the data comes from and how to read the numbers. Nothing
is downloaded, written or sent: the data stays where it is and the report goes to stdout.
`--split final` is the held-out slice: look at it once, after the rules are settled.
"""
from __future__ import annotations

import json
import math
import random
import sys

from remediator.public_eval import evaluate, traces

DATASETS = (*traces.LOADERS, "catalog", "corpus", "loghub2", "ghalogs")


def add_arguments(p) -> None:
    p.add_argument("--dataset", required=True, choices=DATASETS)
    p.add_argument("--path", required=True, help="where the dataset was unpacked")
    p.add_argument("--split", choices=("dev", "final"), default="dev",
                   help="dev: train on the first 60%% of decisions in time, score the next 20%%; "
                        "final: train on the first 80%%, score the last 20%% (held out: look "
                        "once, at the end)")
    p.add_argument("--sample", type=int, default=None,
                   help="google-2011/philly: keep this many randomly chosen tasks or jobs "
                        "that have a failed attempt, plus the rest of their attempts (seeded)")
    p.add_argument("--judges", type=int, default=0, metavar="N",
                   help="also score a balanced sample of N decision points with Jev (needs "
                        "JEV_API_KEY in the environment; one call each) and with a local "
                        "model (--llm-model); default 0: none")
    p.add_argument("--llm-model", default="", help="a local chat model tag, e.g. llama3.1")
    p.add_argument("--uncapped", action="store_true",
                   help="score the rules without the product's retry limits (MAX_ASIS_RETRIES, "
                        "MAX_TRIES)")
    p.add_argument("--json", action="store_true", help="print the report as JSON")


def _sample(attempts, n, seed=7):
    groups = sorted({a.group for a in attempts if a.outcome == "failed"})
    keep = set(random.Random(seed).sample(groups, min(n, len(groups))))
    return [a for a in attempts if a.group in keep]


def hadoop_apps(attempts, split: str) -> set:
    """The applications of one split. Rules have nothing to train, so the split only has
    to keep what was looked at while changing them apart from what is scored at the end:
    within each fault label, in time order, the last 35% of the applications are `final`.
    (A pure time split would put whole fault types on one side: the faults were injected
    one kind after another.)"""
    first = {}
    for a in attempts:
        first[a.app] = min(first.get(a.app, a.start), a.start)
    by_label = {}
    for a in attempts:
        by_label.setdefault(a.label, set()).add(a.app)
    final = set()
    for apps in by_label.values():
        ordered = sorted(apps, key=first.get)
        final |= set(ordered[len(ordered) - math.ceil(len(ordered) * 0.35):])
    every = set(first)
    return final if split == "final" else every - final


def report(dataset: str, path: str, split: str = "dev", sample: int | None = None,
           judges: int = 0, llm_model: str = "", capped: bool = True) -> dict:
    if dataset == "catalog":
        from remediator.public_eval import catalog
        return {"dataset": "catalog", **catalog.report(catalog.build(path))}
    if dataset == "loghub2":
        from remediator.public_eval import loghub2
        return {"dataset": "loghub2", "split": split, **loghub2.report(path, split)}
    if dataset == "ghalogs":
        from remediator.public_eval import ghalogs
        return {"dataset": "ghalogs", "split": split, **ghalogs.report(path, split)}
    if dataset == "corpus":
        from remediator.public_eval import corpus
        return {"dataset": "corpus", "split": split, **corpus.report(path, split)}
    attempts = traces.LOADERS[dataset](path)
    if sample:
        attempts = _sample(attempts, sample)
    out = {"dataset": dataset, "split": split, "attempts": len(attempts),
           "failed_attempts": sum(a.outcome == "failed" for a in attempts)}
    if dataset == "loghub-hadoop":
        part = hadoop_apps(attempts, split)
        sel = [a for a in attempts if a.app in part]
        rows = evaluate.classify(sel)
        out["classification"] = {"apps": len(part), **evaluate.classification_report(rows)}
        out["grouping"] = [evaluate.grouping_report(sel, w) for w in (86400, None, 600)]
    pts = evaluate.decision_points(attempts, capped=capped)
    out["decision_points"] = len(pts)
    out["rerun"] = evaluate.rerun_report(pts, attempts, split)
    if judges:
        from remediator import jev, llm_judge
        from remediator.public_eval import judges as J
        out["judges"] = J.compare(pts, attempts, split, judges, jev.from_env(),
                                  llm_judge.LlmClient(llm_model) if llm_model else None)
    return out


def _fmt(s: dict | None) -> str:
    if not s or s.get("p") is None:
        return "n=0" if s else "-"
    lo, hi = s["ci95"]
    return f"{s['p']:.3f} ({s['k']}/{s['n']}, 95% {lo:.2f}-{hi:.2f})"


def render(r: dict) -> str:
    if r["dataset"] == "catalog":
        L = ["identifiers each project defines, against what the classifier recognises"]
        for proj, v in r["projects"].items():
            L.append(f"  {proj:<24} identifiers {v['identifiers']:>5}  typed {v['typed']:>3}  "
                     f"recognised {_fmt(v['typed_recognised'])}  left unknown "
                     f"{_fmt(v['typed_left_unknown'])}  no type in the taxonomy {v['no_type_exists']}"
                     f"  not failures {v['not_failures']}")
            L.append(f"  {'':<24} deterministic/by design as expected "
                     f"{_fmt(v['deterministic_or_unknown_by_design'])}")
            L.append(f"  {'':<24} a re-run still allowed where the answer is no/depends "
                     f"{_fmt(v['rerun_allowed_where_the_answer_is_stop'])}")
            if v["typed_missed"]:
                L.append(f"  {'':<24} missed: {'; '.join(v['typed_missed'][:6])}")
        L.append("per type, over all identifiers:")
        for t, v in r["types"].items():
            L.append(f"  {t:<24} precision {_fmt(v['precision'])}  recall {_fmt(v['recall'])}")
        return "\n".join(L)
    if r["dataset"] == "loghub2":
        from remediator.public_eval import loghub2
        return loghub2.render(r)
    if r["dataset"] == "ghalogs":
        from remediator.public_eval import ghalogs
        return ghalogs.render(r)
    if r["dataset"] == "corpus":
        from remediator.public_eval import corpus
        return corpus.render(r, _fmt)
    L = [f"dataset {r['dataset']}  split {r['split']}  attempts {r['attempts']}  "
         f"failed {r['failed_attempts']}  decision points {r['decision_points']}"]
    c = r.get("classification")
    if c:
        L += ["", f"classification ({c['apps']} applications, {c['n_failed']} failed attempts; "
              f"{c['n_mapped']} mapped, excluded {c['excluded']})",
              f"  accuracy over mapped   {_fmt(c['accuracy_over_mapped'])}",
              f"  precision when named   {_fmt(c['precision_of_named'])}",
              f"  unknown rate           {_fmt(c['unknown_rate'])}"]
        for lab, v in c["per_label"].items():
            L.append(f"  label {lab:<22} recall {_fmt(v['recall'])}  unknown {_fmt(v['unknown'])}"
                     f"  accepts {','.join(v['accepts'])}")
        for t, v in c["per_type_precision"].items():
            L.append(f"  type {t:<24} precision {_fmt(v)}")
        L.append(f"  confusion {json.dumps(c['confusion'])}")
    for g in r.get("grouping", []):
        L += ["", f"incident grouping (window {g['window_s']}s): {g['groups']} groups, "
              f"{g['groups_with_2plus']} with 2+, ungrouped {g['ungrouped']}",
              f"  pair precision, same run and machine   {_fmt(g['pair_precision'])}",
              f"  pair precision, same fault and machine {_fmt(g['pair_precision_loose'])}"]
    rr = r["rerun"]
    L += ["", f"re-run judgment, split {rr['split']}: train {rr['n_train']}, scored {rr['n_eval']} "
          f"(next attempt succeeded: {_fmt(rr['base_rate_success'])})"]
    for p in rr.get("policies", []):
        L.append(f"  {p['policy']:<16} allowed {_fmt(p['allowed'])}")
        L.append(f"  {'':<16} precision {_fmt(p['precision'])}  wrongly allowed same way "
                 f"{_fmt(p['wrongly_allowed_same_way'])}  recall {_fmt(p['recall_of_successes'])}")
    if rr.get("auc"):
        L.append("  ranking (AUC of next-success): " + ", ".join(
            f"{k} {v['auc']}" for k, v in rr["auc"].items()))
    j = r.get("judges")
    if j:
        L += ["", f"judges on a balanced sample: {j['n']} points, {j['positives']} next-succeeded; "
              f"failed calls {j['failed_calls']}"]
        for name, v in j["scorers"].items():
            L.append(f"  {name:<13} n={v['n']} AUC {v['auc']}  top-half precision "
                     f"{_fmt(v['top_half_precision'])}")
    if rr.get("model_chosen"):
        L.append(f"  small model = {rr['model_chosen']} (tail {rr['model_tail']})")
    if rr.get("top10"):
        L.append("  precision of the best-scored 10%: " + ", ".join(
            f"{k} {_fmt(v)}" for k, v in rr["top10"].items()))
    for code, v in rr.get("by_error_type", {}).items():
        L.append(f"  type {code:<22} n={v['n']} next succeeded {_fmt(v['next_succeeded'])} "
                 f"rules allow={v['rule_allows']}")
    return "\n".join(L)


def run(args) -> int:
    r = report(args.dataset, args.path, args.split, args.sample, args.judges, args.llm_model,
               not args.uncapped)
    print(json.dumps(r, indent=1, default=str) if args.json else render(r))
    return 0
