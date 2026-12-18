"""Metrics over public traces: classification, re-run judgment, incident grouping.

Every number is reported with its n. Splits are by time: the model is trained on the
earlier decisions and scored on later ones; rules have nothing to train, but are scored
on the same later slice so that every policy is compared on the same rows.
"""
from __future__ import annotations

import bisect
import collections
import math

from remediator import config, model
from remediator.public_eval import judge as J

# Dataset label -> the error types that are a correct answer for it. A label that is not
# here is excluded from the classification metrics and counted ("unmappable").
# 'machine_down' is also read by its symptoms on other hosts (the connection to the dead
# one fails), so network_transient counts as a right answer for it; 'disk_full' is
# disk_space only.
LABEL_MAP = {
    "machine_down": {"executor_lost", "network_transient", "shuffle_fetch", "node_lost",
                     "host_unreachable", "connection_lost"},
    "network_disconnection": {"network_transient", "host_unreachable", "connection_lost"},
    "disk_full": {"disk_space"},
}
EXCLUDED = {"normal": "no injected fault: an attempt failing here has no known cause"}

DEV_END, FINAL_START = 0.6, 0.8        # shares of the decision points in time order


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float] | None:
    """95% Wilson interval of a share, or None for n=0."""
    if not n:
        return None
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return round(max(0.0, c - h), 3), round(min(1.0, c + h), 3)


def share(k: int, n: int) -> dict:
    return {"k": k, "n": n, "p": round(k / n, 3) if n else None, "ci95": wilson(k, n)}


# ------------------------------------------------------------------ classification

def classify(attempts, ruleset=None) -> list[dict]:
    """Judge every failed attempt. Returns one row per attempt."""
    rows = []
    for a in attempts:
        if a.outcome != "failed":
            continue
        j = J.judge_attempt(a, ruleset)
        rows.append({"attempt": a, "label": a.label, **j})
    return rows


def classification_report(rows: list[dict]) -> dict:
    """Per-type precision and per-label recall against the dataset's labels.

    precision(T): of the attempts called T whose label is mapped, the share whose label
    accepts T. recall(L): of the attempts with label L, the share called one of L's
    accepted types. unknown rate: share called `unknown` among the mapped. Unmappable
    labels (EXCLUDED) are counted and left out of every share.
    """
    mapped = [r for r in rows if r["label"] in LABEL_MAP]
    excluded = collections.Counter(r["label"] for r in rows if r["label"] not in LABEL_MAP)
    called = collections.Counter(r["error_code"] for r in mapped)
    right = collections.Counter(r["error_code"] for r in mapped
                                if r["error_code"] in LABEL_MAP[r["label"]])
    per_type = {c: share(right[c], n) for c, n in sorted(called.items()) if c != "unknown"}
    per_label = {}
    for lab, ok in LABEL_MAP.items():
        sel = [r for r in mapped if r["label"] == lab]
        per_label[lab] = {"accepts": sorted(ok),
                          "recall": share(sum(r["error_code"] in ok for r in sel), len(sel)),
                          "unknown": share(sum(r["error_code"] == "unknown" for r in sel),
                                           len(sel))}
    confusion = collections.defaultdict(collections.Counter)
    for r in mapped:
        confusion[r["label"]][r["error_code"]] += 1
    correct = sum(r["error_code"] in LABEL_MAP[r["label"]] for r in mapped)
    named = [r for r in mapped if r["error_code"] != "unknown"]
    return {"n_failed": len(rows), "n_mapped": len(mapped), "excluded": dict(excluded),
            "accuracy_over_mapped": share(correct, len(mapped)),
            "precision_of_named": share(sum(r["error_code"] in LABEL_MAP[r["label"]]
                                            for r in named), len(named)),
            "unknown_rate": share(sum(r["error_code"] == "unknown" for r in mapped), len(mapped)),
            "per_type_precision": per_type, "per_label": per_label,
            "confusion": {k: dict(v) for k, v in confusion.items()}}


# ------------------------------------------------------------------ decision points

def cap(action: str) -> int:
    """How many earlier attempts a run may have had for the rules' answer to stand: the
    product's own limits, re-runs without any change (retry, retry_after) at most
    REMEDIATOR_MAX_ASIS_RETRIES, and a run's attempts at most REMEDIATOR_MAX_TRIES."""
    return config.MAX_ASIS_RETRIES if action in ("retry", "retry_after") else config.MAX_TRIES - 1


def decision_points(attempts, ruleset=None, capped: bool = True) -> list[dict]:
    """One point per failed attempt that has a later attempt of the same group.

    capped=False leaves out the product's retry limits (see cap): the rules' raw answer.

    outcome: 1 if that next attempt succeeded, 0 if it failed (or was an attempt that
    ended the group's trace in a failure), None-excluded: a next attempt that was killed
    by the scheduler, and a failed attempt with no next attempt (nothing shows what a
    re-run would have done). The excluded are counted by the caller.
    """
    by_group = collections.defaultdict(list)
    for a in attempts:
        by_group[a.group].append(a)
    pts, no_next, killed_next = [], 0, 0
    for g in by_group.values():
        g.sort(key=lambda x: x.n)
        for i, a in enumerate(g):
            if a.outcome != "failed":
                continue
            if i + 1 >= len(g):
                no_next += 1
                continue
            nxt = g[i + 1]
            if nxt.outcome == "killed":
                killed_next += 1
                continue
            j = J.judge_attempt(a, ruleset)
            j["allow_raw"] = j["allow"]
            j["allow"] = j["allow"] and (not capped or a.n < cap(j["action"]))
            nj = J.judge_attempt(nxt, ruleset) if nxt.outcome == "failed" else None
            pts.append({"a": a, "next": nxt, "t": a.end, "y": int(nxt.outcome == "success"),
                        "same": nj is not None and nj["error_code"] == j["error_code"],
                        **j})
    pts.sort(key=lambda p: p["t"])
    return pts


def split(pts: list[dict], which: str) -> tuple[list[dict], list[dict]]:
    """(train, eval) by time. 'dev': train on the first 60%, evaluate on the next 20%;
    'final': train on the first 80%, evaluate on the last 20%."""
    n = len(pts)
    a, b = int(n * DEV_END), int(n * FINAL_START)
    return (pts[:a], pts[a:b]) if which == "dev" else (pts[:b], pts[b:])


# ------------------------------------------------------------------ features

class Track:
    """What the remediator would know about a machine and an error type at time t: the
    outcomes of earlier attempts that had already ended. Built once, queried causally."""

    def __init__(self, attempts, key=None):
        """`key(attempt)` names what the history is kept for: the machine by default."""
        self.key = key or (lambda a: a.machine)
        self.by_machine = collections.defaultdict(list)     # key -> [(end, failed)]
        for a in sorted(attempts, key=lambda x: x.end):
            if a.outcome != "killed" and self.key(a):
                self.by_machine[self.key(a)].append((a.end, a.outcome == "failed"))
        self.ends = {m: [e for e, _ in v] for m, v in self.by_machine.items()}

    def machine(self, m, t, window=None) -> tuple[int, int]:
        """(attempts that ended before t on m, of which failed), within `window` seconds."""
        v = self.by_machine.get(m)
        if not v:
            return 0, 0
        hi = bisect.bisect_left(self.ends[m], t)
        lo = bisect.bisect_left(self.ends[m], t - window) if window else 0
        sel = v[lo:hi]
        return len(sel), sum(f for _, f in sel)


def _bucket(x: int | float, edges) -> str:
    return str(sum(x >= e for e in edges))


def mode_of(p: dict) -> str:
    """The failure mode: the rules' own, and for a trace without error text how long the
    attempt ran before it ended (the evidence has `duration_s`) and how the scheduler
    ended it (Google's end event)."""
    a = p["a"]
    if p["mode"] or a.text:
        return p["mode"] or "none"
    d = a.end - a.start
    bucket = "lt1m" if d < 60 else "lt10m" if d < 600 else "lt1h" if d < 3600 else \
        "lt6h" if d < 21600 else "ge6h"
    return f"{(a.meta or {}).get('end_event', 'ended')}:{bucket}"


def submitter(a) -> str | None:
    """Whose earlier attempts are the 'job' history: the Hadoop application, the Google
    job, the Philly user (a recurring submitter, as a recurring job is to the product)."""
    return (a.meta or {}).get("user") or a.app


def features(p: dict, track: Track, seen: collections.Counter, jobs: Track | None = None) -> dict:
    """The model's features of a point, from what was known before the failure ended.

    They are the product model's feature shape (model.features), filled from a trace:
    kind=retry; error_code and failure_mode are the rules' classification; job_kind a
    coarse workload class; `attempt` the attempt number; `incident_members` the failures
    on the same machine in the last hour; job_value.* the machine's track record
    (outcomes, smoothed failure-free rate); job_action.* the same for the submitter's earlier
    attempts (Hadoop application, Google job, Philly user); others_error_action.* the track record of
    this error type so far.
    """
    a = p["a"]
    nm, nf = track.machine(a.machine, a.end)
    hn, hf = track.machine(a.machine, a.end, 3600)
    jn, jf = (jobs or Track([], submitter)).machine(submitter(a), a.end)
    m = a.meta or {}
    kind = (f"gpu{_bucket(m.get('gpus', 0), (2, 5, 9))}" if a.dataset == "philly"
            else f"prio{_bucket(m.get('priority', 0), (1, 2, 9, 10))}" if a.dataset == "google"
            else a.group.rsplit("/", 1)[-1][:1])
    n, s = seen[(p["error_code"], "n")], seen[(p["error_code"], "s")]
    return {"version": model.FEATURE_VERSION,
            "cat": {"error_code": p["error_code"], "failure_mode": mode_of(p),
                    "kind": "retry", "job_kind": kind, "job_type": a.dataset,
                    "target_path": str(m.get("sched_class", "none")),
                    "rule_answer": "yes" if p["allow"] else "no"},
            "num": {"attempt": a.n, "incident_members": hf,
                    "job_value.n": nm, "job_value.rate": round((nm - nf + 1) / (nm + 2), 4),
                    "others_error_action.n": n,
                    "others_error_action.rate": round((s + 1) / (n + 2), 4),
                    "job_action.n": jn, "job_action.rate": round((jn - jf + 1) / (jn + 2), 4)},
            "signals": []}


def rows_for(pts: list[dict], track: Track, jobs: Track | None = None) -> list[dict]:
    """Model rows for pts, in time order, error-type counts built only from earlier rows."""
    seen: collections.Counter = collections.Counter()
    rows = []
    for p in pts:
        rows.append({"features": features(p, track, seen, jobs), "label": p["y"], "p": p})
        seen[(p["error_code"], "n")] += 1
        seen[(p["error_code"], "s")] += p["y"]
    return rows


# ------------------------------------------------------------------ re-run judgment

def _policy_row(name: str, sel: list[dict], allow: list[bool], total_ok: int) -> dict:
    ok = [p for p, al in zip(sel, allow) if al]
    won = sum(p["y"] for p in ok)
    same = sum(1 for p in ok if not p["y"] and p["same"])
    return {"policy": name, "allowed": share(len(ok), len(sel)),
            "precision": share(won, len(ok)),
            "wrongly_allowed": share(len(ok) - won, len(ok)),
            "wrongly_allowed_same_way": share(same, len(ok)),
            "recall_of_successes": share(won, total_ok)}


def fit_chosen(rows: list[dict]) -> tuple[dict | None, str, dict]:
    """The product's choice between the counts and the logistic model (model.train): fit
    both on the first 70% of the training rows, keep the logistic one only if its Brier
    score on the last 30% beats the counts by more than 0.005, then refit it on all of
    them. Returns (logistic or None for 'the counts are the model', chosen, tail scores)."""
    cut = int(len(rows) * 0.7)
    head, tail = rows[:cut], rows[cut:]
    y = [r["label"] for r in tail]
    if len({r["label"] for r in head}) < 2 or len(set(y)) < 2:
        return None, "baseline", {"n": len(tail)}
    base = model.fit_baseline(head)
    b_base = model.brier(y, [model.score_baseline(base, r["features"]) for r in tail])
    lg = model.fit_logistic(head)
    sc = [model.score_logistic(lg, r["features"]) for r in tail]
    keep = [(a, b) for a, b in zip(y, sc) if b is not None]
    b_lg = model.brier([a for a, _ in keep], [b for _, b in keep]) if keep else None
    info = {"n": len(tail), "brier_counts": b_base, "brier_logistic": b_lg}
    if b_lg is not None and b_lg < b_base - 0.005:
        return model.fit_logistic(rows), "logistic", info
    return None, "baseline", info


def top_share(y: list[int], s: list[float], frac: float = 0.1) -> dict:
    """Precision among the `frac` best-scored rows (ties broken by order): the
    model's ranking read as a policy that re-runs only the top of the list."""
    k = max(1, int(len(y) * frac))
    order = sorted(range(len(y)), key=lambda i: -s[i])[:k]
    return share(sum(y[i] for i in order), k)


def rerun_report(pts: list[dict], attempts, which: str, retries: int = 2) -> dict:
    """Score the policies on the evaluation slice of `which` ('dev' or 'final').

    Policies: fixed (Airflow-style: re-run while the attempt number is below `retries`),
    escalate (never re-run), track (smoothed counts of the product's baseline, re-run at
    >= 0.5), model (the product's logistic model, trained on the earlier slice, re-run at
    >= 0.5; unscored points are escalated), rules (the remediator's rules alone) and
    rules_and_model (the rules may re-run only what the model also accepts: the model
    can only say no, as designed).
    """
    train, test = split(pts, which)
    track, jobs = Track(attempts), Track(attempts, submitter)
    # the test rows continue the error-type counts after the training rows
    all_rows = rows_for(train + test, track, jobs)
    tr_rows, te_rows = all_rows[:len(train)], all_rows[len(train):]
    out = {"split": which, "n_points": len(pts), "n_train": len(train), "n_eval": len(test),
           "base_rate_success": share(sum(p["y"] for p in test), len(test))}
    if not test:
        return out
    total_ok = sum(p["y"] for p in test)
    y = [p["y"] for p in test]
    rows = [_policy_row("fixed_retry", test, [p["a"].n < retries for p in test], total_ok),
            _policy_row("always_escalate", test, [False] * len(test), total_ok),
            _policy_row("rules", test, [p["allow"] for p in test], total_ok)]
    scores = {}
    if len({r["label"] for r in tr_rows}) == 2:
        base = model.fit_baseline(tr_rows)
        sb = [model.score_baseline(base, r["features"]) for r in te_rows]
        scores["track"] = sb
        rows.append(_policy_row("track_record", test, [s >= 0.5 for s in sb], total_ok))
        try:
            lg, out["model_chosen"], out["model_tail"] = fit_chosen(tr_rows)
            sl = ([model.score_logistic(lg, r["features"]) for r in te_rows] if lg
                  else [None] * len(te_rows))
            keep = [s if s is not None else sb[i] for i, s in enumerate(sl)]
            scores["model"] = keep
            rows.append(_policy_row("small_model", test, [s >= 0.5 for s in keep], total_ok))
            rows.append(_policy_row("rules_and_model", test,
                                    [p["allow"] and s >= 0.5 for p, s in zip(test, keep)],
                                    total_ok))
            out["model_unscored"] = sum(s is None for s in sl)
            if not lg:
                scores["model"] = sb
        except model.ModelError as e:
            out["model_error"] = str(e)
    out["policies"] = rows
    out["top10"] = {k: top_share(y, v) for k, v in scores.items()}
    out["top10"]["rules(allow=1)"] = top_share(y, [float(p["allow"]) for p in test])
    out["auc"] = {k: {"auc": model.auc(y, v), "brier": model.brier(y, v), "n": len(y)}
                  for k, v in scores.items()}
    out["auc"]["rules(allow=1)"] = {"auc": model.auc(y, [float(p["allow"]) for p in test]),
                                    "n": len(y)}
    out["by_error_type"] = {}
    for code in sorted({p["error_code"] for p in test}):
        sel = [p for p in test if p["error_code"] == code]
        out["by_error_type"][code] = {"n": len(sel), "next_succeeded": share(
            sum(p["y"] for p in sel), len(sel)), "rule_allows": sel[0]["allow"]}
    return out


# ------------------------------------------------------------------ incident grouping

def grouping_report(attempts, window_s: int | None = None) -> dict:
    """Group the failed attempts of a trace the way the remediator groups failures that
    name a resource: same error type, same resource (here the machine), within the
    resource window of each other's last failure. A pair in one group is right when the
    two failures share a cause the dataset knows. Strict: the same application run (so
    the same injected fault) on the same machine. Loose: the same kind of injected fault
    on the same machine, in any run (a machine that stays down across runs is one
    incident to an operator).

    Only for traces with a cause label and error text (Hadoop); precision is over
    pairs of failed attempts the grouping put together. The `unknown` failures cannot be
    grouped (no resource): counted as ungrouped.
    """
    window = window_s or config.window_for("node")
    rows = [r for r in classify(attempts) if r["label"] in LABEL_MAP]
    rows.sort(key=lambda r: r["attempt"].end)
    last: dict[tuple, int] = {}
    last_t: dict[tuple, float] = {}
    groups: dict[int, list[dict]] = collections.defaultdict(list)
    ungrouped = 0
    for r in rows:
        a = r["attempt"]
        if r["error_code"] == "unknown" or not a.machine:
            ungrouped += 1
            continue
        key = (r["error_code"], a.machine)
        if key in last and a.end - last_t[key] <= window:
            gid = last[key]
        else:
            gid = len(groups) + len(last) + 1
            last[key] = gid
        last_t[key] = a.end
        groups[gid].append(r)
    pairs = right = loose = 0
    for g in groups.values():
        for i in range(len(g)):
            for j in range(i + 1, len(g)):
                pairs += 1
                a, b = g[i]["attempt"], g[j]["attempt"]
                right += a.app == b.app and a.machine == b.machine
                loose += a.label == b.label and a.machine == b.machine
    return {"window_s": window, "n_failed_mapped": len(rows), "ungrouped": ungrouped,
            "groups": len(groups), "groups_with_2plus": sum(len(g) > 1 for g in groups.values()),
            "pair_precision": share(right, pairs),
            "pair_precision_loose": share(loose, pairs)}
