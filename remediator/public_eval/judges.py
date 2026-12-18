"""Jev and a local language model on a small sample of a trace's decision points.

Each point becomes the state the product sends (shadow.build_context: categories, a
track record in words, nothing the trace wrote), for the candidate "re-run immediately
with no change". The judge's answer is a probability that the next attempt completes;
it is compared with the label (did it) by AUC on the same rows as the counts and the
small model. The sample is balanced between the two outcomes (the base rate is low, a
random sample would hold a handful of successes), so AUC and the top-half precision are
meaningful and calibration is not.

Jev is called only when JEV_API_KEY is in the environment, and a local model only when
`--llm-model` names one that a server answers. A call that fails is counted, not retried.
"""
from __future__ import annotations

import collections
import random
import types

from remediator import jev, llm_judge, model, shadow
from remediator.public_eval import evaluate


def _record(prior: list[dict]) -> dict:
    won = sum(p["y"] for p in prior)
    return {"succeeded": won, "failed_same": sum(1 for p in prior if not p["y"] and p["same"]),
            "failed_other": sum(1 for p in prior if not p["y"] and not p["same"])}


def _ran(a) -> str:
    d = a.end - a.start
    return ("under a minute" if d < 60 else "under 10 minutes" if d < 600 else
            "under an hour" if d < 3600 else "under 6 hours" if d < 21600 else "6 hours or more")


def state_for(p: dict, pts: list[dict]) -> dict:
    """The product's state for one point, with the track record built only from points
    whose next attempt had already ended before this failure ended."""
    a, t = p["a"], p["t"]
    done = [q for q in pts if q["next"].end < t and q is not p]
    prec = {"job_action": _record([q for q in done if evaluate.submitter(q["a"]) == evaluate.submitter(a)]),
            "job_value": _record([q for q in done if a.machine and q["a"].machine == a.machine]),
            "others_error_action": _record([q for q in done if q["error_code"] == p["error_code"]]),
            "others_error_value": _record([q for q in done if q["error_code"] == p["error_code"]])}
    evidence = {"ran_for": _ran(a)}
    end = (a.meta or {}).get("end_event")
    if end:
        evidence["scheduler_ended_it_as"] = end.lower()
    return shadow.build_context(
        run=types.SimpleNamespace(attempt=a.n), cls={"error_code": p["error_code"],
                                                    "failure_mode": p["mode"]},
        signal_keys=[], max_tries=3, group=None, candidate={"kind": "retry", "position": 1},
        evidence=evidence, precedent=prec, ladder=None)


def compare(pts: list[dict], attempts, which: str, n: int = 60, jev_client=None,
            llm_client=None, seed: int = 7) -> dict:
    """Score a balanced sample of the evaluation slice with the counts, the small model and
    each judge given. Returns AUC per scorer with its n, and the calls that failed."""
    train, test = evaluate.split(pts, which)
    rng = random.Random(seed)
    pos = [p for p in test if p["y"]]
    neg = [p for p in test if not p["y"]]
    sample = rng.sample(pos, min(n // 2, len(pos))) + rng.sample(neg, min(n // 2, len(neg)))
    rng.shuffle(sample)
    track, jobs = evaluate.Track(attempts), evaluate.Track(attempts, evaluate.submitter)
    rows = evaluate.rows_for(pts, track, jobs)
    index = {id(r["p"]): r for r in rows}
    tr = [index[id(p)] for p in train]
    scores: dict[str, list] = {"track_record": [], "small_model": [], "jev": [], "llm": []}
    if len({r["label"] for r in tr}) == 2:
        base = model.fit_baseline(tr)
        lg, _, _ = evaluate.fit_chosen(tr)
    else:
        base = lg = None
    failed = collections.Counter()
    for p in sample:
        f = index[id(p)]["features"]
        sb = model.score_baseline(base, f) if base else None
        sl = (model.score_logistic(lg, f) if lg else None)
        scores["track_record"].append(sb)
        scores["small_model"].append(sl if sl is not None else sb)
        for name, client in (("jev", jev_client), ("llm", llm_client)):
            if client is None:
                scores[name].append(None)
                continue
            ans = client.score(state_for(p, pts))
            scores[name].append(ans.score if ans.status == jev.OK else None)
            if ans.status != jev.OK:
                failed[f"{name}:{ans.status}"] += 1
    y = [p["y"] for p in sample]
    out = {"n": len(sample), "positives": sum(y), "failed_calls": dict(failed), "scorers": {}}
    for name, sc in scores.items():
        keep = [(a, b) for a, b in zip(y, sc) if b is not None]
        if len(keep) < 2:
            continue
        ys, ps = [k[0] for k in keep], [k[1] for k in keep]
        top = sorted(range(len(ys)), key=lambda i: -ps[i])[:len(ys) // 2]
        out["scorers"][name] = {"n": len(ys), "auc": model.auc(ys, ps),
                                "top_half_precision": evaluate.share(sum(ys[i] for i in top),
                                                                     len(top))}
    return out
