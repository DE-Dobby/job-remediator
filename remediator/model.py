"""Score an eligible retry using reviewed and output-verified ledger outcomes.

The local model is off by default. Policy can only tighten a rule after its
own checks. See docs/classifier.md and docs/judges.md.

    features(...)       the allow-listed facts about one failure and one candidate, as
                        they are at judgment time; stored in judgment.features
    train(rows)         baseline (smoothed counts) and logistic regression, time split,
                        the one that does better on the later block is kept
    Model.score(feat)   a number, or None (no model for this): microseconds, no network
    load(), save()      the model is a JSON file in REMEDIATOR_MODEL_DIR, never a pickle
                        and never in the ledger or the repository
    evaluate(rows)      baselines, reliability and the comparison on a later block
    score_shadow(...)   called by core.judge: features are stored even when there is no
                        model, which is how the data to train one first accumulates

Never a feature: log text, messages, configuration values other than the candidate's own
knob, and any name (job, DAG, table, path, host, pod). A job enters through counts only.
A setting path such as 'executor.memory' is the candidate's knob, not a name.

Training needs scikit-learn (the `model` extra); scoring and the baseline need nothing.
"""
from __future__ import annotations

import datetime
import hashlib
import json
import math
import os
import pathlib
import re
import tempfile

from remediator import _workload, config

FEATURE_VERSION = "1"
SCHEMA_VERSION = 30                 # verified outcomes and action-specific reviews
JUDGE = "model"
FORMAT = 1
WORKLOAD_FORMAT = 2                 # old readers must never ignore a learned size rule
MIN_RUNS, MIN_JOBS = 10, 3          # per error type, with MIN_OUTCOMES (starting values)
MIN_CELL = 5                        # outcomes a baseline cell needs to be used
PRIOR = (1.0, 1.0)                  # Beta(a, b): a placeholder, not a measured value
TEST_SHARE = 0.3                    # the later part of each job's judgments is the test
FINAL = ("succeeded", "failed_same", "failed_other")
SCOPES = ("job_error_action", "job_action", "job_value", "others_error_action",
          "others_error_value", "run_value")
CATEGORIES = ("error_code", "failure_mode", "provenance", "job_type", "job_kind", "kind",
              "target_path", "rerun_safe", "env", "in_incident", "rule_answer")
REQUIRED = ("error_code", "kind")   # a value of these never seen in training: no score
NUMBERS = ("attempt", "attempts_left", "delay_s", "step_ratio", "ladder_step", "ladder_left",
           "asis_retries", "incident_members",
           *(f"{s}.{k}" for s in SCOPES for k in ("n", "rate")))
SIZE = re.compile(r"^(\d+(?:\.\d+)?)([kmgt]?)b?$", re.I)
UNIT = {"": 1 / 1048576, "k": 1 / 1024, "m": 1, "g": 1024, "t": 1048576}


class ModelError(RuntimeError):
    """The model cannot be trained or used (no scikit-learn, no data, a mismatched file)."""


def mib(value) -> float | None:
    """Return a Spark size ('1536m', '2g') in MiB, or None if it is not one."""
    m = SIZE.match(str(value or "").strip())
    return float(m.group(1)) * UNIT[m.group(2).lower()] if m else None


def _has_unit(value):
    match = SIZE.fullmatch(str(value))
    return bool(match and match.group(2))


def _counts(rec: dict | None) -> tuple[int, float]:
    """(outcomes, smoothed success rate) of one scope of ledger.precedents()."""
    rec = rec or {}
    s = rec.get("succeeded", 0)
    n = s + rec.get("failed_same", 0) + rec.get("failed_other", 0)
    return n, round((s + PRIOR[0]) / (n + PRIOR[0] + PRIOR[1]), 4)


def features(*, run, cls: dict, signal_keys: list[str], candidate: dict, precedent: dict | None,
             group: dict | None, provenance: str | None, rerun_safe: str | None,
             max_tries: int, asis_retries: int = 0, ladder: dict | None = None,
             env: str | None = None, input_rows: int | None = None,
             verified_retry: bool = False) -> dict:
    """Build the features of one failure and one candidate, as of the judgment.

    Args:
        run: the failed attempt.
        cls: the classification (error_code, failure_mode).
        signal_keys: the failure's fixed-vocabulary signal keys.
        candidate: the stored candidate (kind, target_path, from_value, to_value, delay_s,
            position).
        precedent: ledger.precedents() for it, or None if it could not be read.
        group: the failure's incident grouping, or None.
        provenance: 'reproduced' or 'by_name'.
        rerun_safe: the job's declared re-run safety.
        asis_retries: earlier attempts of this run that were re-run unchanged.
        ladder: candidates.ladder() output, or None.
        input_rows: trusted count from the frozen input before the retry, if available.
        verified_retry: output verification showed the failed attempt wrote nothing.

    Returns:
        {"version", "cat": {name: value}, "num": {name: number}, "signals": [keys]}.
        Every value is a category from a closed list, a count or a ratio.
    """
    _workload.validate(input_rows)
    p = precedent or {}
    before, after = mib(candidate.get("from_value")), mib(candidate.get("to_value"))
    num = {"attempt": run.attempt, "attempts_left": max(0, max_tries - run.attempt),
           "delay_s": candidate.get("delay_s") or 0,
           "step_ratio": round(after / before, 4) if before and after else 0.0,
           "ladder_step": (ladder or {}).get("step", 0),
           "ladder_left": (ladder or {}).get("steps_left_after", 0),
           "asis_retries": asis_retries,
           "incident_members": (group or {}).get("members") or 0}
    if (input_rows and candidate["kind"] == "adjust" and before and after
            and 0 < before < after < math.inf
            and all(_has_unit(candidate[k]) for k in ("from_value", "to_value"))):
        num.update(input_rows=input_rows, from_mib=before, to_mib=after)
        if verified_retry:
            num["verified_retry"] = 1
    for scope in SCOPES:
        num[f"{scope}.n"], num[f"{scope}.rate"] = _counts(p.get(scope))
    cat = {"error_code": cls["error_code"], "failure_mode": cls.get("failure_mode") or "none",
           "provenance": provenance or "unknown", "job_type": run.job_type,
           "job_kind": run.job_kind, "kind": candidate["kind"],
           "target_path": candidate.get("target_path") or "none",
           "rerun_safe": rerun_safe or "unknown", "env": env or config.ENV,
           "in_incident": "yes" if (group or {}).get("incident_id") else "no",
           "rule_answer": "yes" if candidate.get("position") == 1 else "no"}
    return {"version": FEATURE_VERSION, "cat": cat, "num": num,
            "signals": sorted(set(signal_keys))}


# ---------------------------------------------------------------- the baseline

def _levels(f: dict) -> list[tuple]:
    """The cells of one row, narrowest first: where the smoothed counts are kept."""
    c = f["cat"]
    knob = (c["kind"], c["target_path"], f["num"].get("delay_s") or 0)
    return [("cell", c["error_code"], c["failure_mode"], *knob),
            ("type", c["error_code"], c["kind"]),
            ("kind", c["kind"])]


def fit_baseline(rows: list[dict]) -> dict:
    """Count successes and outcomes in every cell of every level, and in all rows."""
    cells: dict[str, list[int]] = {}
    total = [0, 0]
    for r in rows:
        total[0] += r["label"]
        total[1] += 1
        for lv in _levels(r["features"]):
            k = json.dumps(lv)
            cell = cells.setdefault(k, [0, 0])
            cell[0] += r["label"]
            cell[1] += 1
    base = {"cells": cells, "total": total, "min_cell": MIN_CELL, "prior": list(PRIOR)}
    profiles = _workload.fit(rows, MIN_CELL, TEST_SHARE)
    if profiles:
        base["workload"] = profiles
    return base


def score_baseline(base: dict, f: dict) -> float:
    """The smoothed rate (successes + a) / (outcomes + a + b) of the narrowest cell with
    enough outcomes, else of all rows."""
    a, b = base.get("prior") or PRIOR
    band = _workload.match(base, f)
    if band and not band.get("cap_only"):
        return (band["succeeded"] + a) / (band["outcomes"] + a + b)
    ordinary = None
    for lv in _levels(f):
        s, n = base["cells"].get(json.dumps(lv), (0, 0))
        if n >= base.get("min_cell", MIN_CELL):
            ordinary = (s + a) / (n + a + b)
            break
    if ordinary is None:
        s, n = base["total"]
        ordinary = (s + a) / (n + a + b)
    if band:           # outside the verified sizes: this can only lower the score
        return min(ordinary, (band["succeeded"] + a) / (band["outcomes"] + a + b))
    return ordinary


# ---------------------------------------------------------------- the logistic model

def build_map(rows: list[dict]) -> dict:
    """Fix the columns: every category value and signal key seen, and each number's mean
    and spread, so that serving encodes exactly as training did."""
    cat = {name: sorted({r["features"]["cat"].get(name, "none") for r in rows})
           for name in CATEGORIES}
    sig = sorted({k for r in rows for k in r["features"]["signals"]})
    scale = {}
    for name in NUMBERS:
        xs = [float(r["features"]["num"].get(name, 0)) for r in rows]
        mean = sum(xs) / len(xs)
        sd = math.sqrt(sum((x - mean) ** 2 for x in xs) / len(xs)) or 1.0
        scale[name] = [round(mean, 6), round(sd, 6)]
    return {"cat": cat, "signals": sig, "scale": scale}


def column_names(fmap: dict) -> list[str]:
    cols = [f"{n}={v}" for n in CATEGORIES for v in fmap["cat"][n]]
    return cols + [f"signal:{k}" for k in fmap["signals"]] + list(NUMBERS)


def encode(f: dict, fmap: dict) -> list[float] | None:
    """Return the row's columns, or None when it holds something training never saw in
    a field that matters: an error type, a candidate kind or a signal key. A value the
    model has not seen is not a safe input."""
    for name in REQUIRED:
        if f["cat"].get(name) not in fmap["cat"][name]:
            return None
    if any(k not in fmap["signals"] for k in f["signals"]):
        return None
    out = [1.0 if f["cat"].get(n, "none") == v else 0.0
           for n in CATEGORIES for v in fmap["cat"][n]]
    have = set(f["signals"])
    out += [1.0 if k in have else 0.0 for k in fmap["signals"]]
    for name in NUMBERS:
        mean, sd = fmap["scale"][name]
        out.append((float(f["num"].get(name, 0)) - mean) / sd)
    return out


def _sigmoid(z: float) -> float:
    return 1 / (1 + math.exp(-z)) if z >= 0 else math.exp(z) / (1 + math.exp(z))


def fit_logistic(rows: list[dict], c: float = 1.0) -> dict:
    """Fit an L2-regularised logistic regression (scikit-learn), return it as plain data.

    Raises:
        ModelError: scikit-learn is not installed, or only one class is present.
    """
    try:
        from sklearn.linear_model import LogisticRegression
    except ImportError:
        raise ModelError("training the logistic model needs scikit-learn: "
                         "pip install 'job-remediator[model]'") from None
    if len({r["label"] for r in rows}) < 2:
        raise ModelError("only one outcome class in the training rows")
    fmap = build_map(rows)
    x = [encode(r["features"], fmap) for r in rows]
    y = [r["label"] for r in rows]
    lr = LogisticRegression(C=c, max_iter=2000).fit(x, y)
    return {"map": fmap, "coef": [round(float(w), 8) for w in lr.coef_[0]],
            "intercept": round(float(lr.intercept_[0]), 8), "c": c}


def score_logistic(lg: dict, f: dict) -> float | None:
    x = encode(f, lg["map"])
    if x is None:
        return None
    return _sigmoid(sum(w * v for w, v in zip(lg["coef"], x)) + lg["intercept"])


# ---------------------------------------------------------------- the model file

class Model:
    """A loaded model file: scoring and nothing else."""

    def __init__(self, data: dict) -> None:
        self.data = data
        self.version = data["version"]
        self.use = data["use"]

    def types(self) -> dict:
        return self.data["types"]

    def size_plan(self, f: dict) -> dict | None:
        """For a batch size outside the verified ranges: see _workload.size_plan."""
        try:
            return _workload.size_plan(self.data["baseline"], f) if self.use != "logistic" else None
        except (KeyError, TypeError):
            return None

    def score(self, f: dict) -> float | None:
        """Score one candidate's features, or None: the error type had too little data,
        or a field was never seen in training ('no_model')."""
        if not self.types().get(f["cat"]["error_code"], {}).get("ok"):
            return None
        if f["cat"]["error_code"] not in self.data["baseline_types"]:
            return None
        if self.use == "logistic" and self.data.get("logistic"):
            return score_logistic(self.data["logistic"], f)
        if f["cat"]["kind"] not in self.data["kinds"]:
            return None
        return score_baseline(self.data["baseline"], f)


def path() -> pathlib.Path:
    return pathlib.Path(config.MODEL_DIR) / "model.json"


def save(data: dict, directory: pathlib.Path | None = None) -> pathlib.Path:
    """Write the model as JSON, as `model.json` and as `model-<version>.json`, atomically."""
    directory = pathlib.Path(directory or config.MODEL_DIR)
    directory.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, indent=1, sort_keys=True)
    for name in (f"model-{data['version']}.json", "model.json"):
        fd, tmp = tempfile.mkstemp(dir=directory, prefix=".model-")
        with os.fdopen(fd, "w") as fh:
            fh.write(text)
        os.replace(tmp, directory / name)
    return directory / "model.json"


def load(directory: pathlib.Path | None = None) -> Model | None:
    """Return the model in REMEDIATOR_MODEL_DIR, or None: there is none, it cannot be
    read, or it was built under another ledger schema or feature set (that is the same as
    having no model, and the judge says so)."""
    file = pathlib.Path(directory or config.MODEL_DIR) / "model.json"
    try:
        data = json.loads(file.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or not isinstance(data.get("baseline", {}), dict):
        return None
    expected = WORKLOAD_FORMAT if data.get("baseline", {}).get("workload") else FORMAT
    if (data.get("format") != expected
            or data.get("feature_version") != FEATURE_VERSION
            or data.get("schema_version") != SCHEMA_VERSION):
        return None
    try:
        return Model(data)
    except KeyError:
        return None


# ---------------------------------------------------------------- data, split, metrics

def training_label(row: dict) -> int | None:
    """A successful process alone does not establish a successful recovery.

    A different or unconfirmed human intervention confounds the original action.
    Negative evidence takes precedence over a green run or a positive review.
    """
    if row["status"] not in FINAL:
        return None
    if row.get("has_resolution") and row.get("verified") is None:
        return None
    if (row["status"] != "succeeded" or row.get("appropriate") == "no"
            or row.get("safety_violation") or row.get("output_check") == "failed"
            or row.get("verified") is False):
        return 0
    if row.get("output_check") == "passed" or row.get("verified") is True:
        return 1
    return None


def dataset(raw: list[dict], env: str | None = None) -> list[dict]:
    """Turn ledger rows (ledger.model_rows) into labelled rows, one per run and one per
    incident (the first), so that an outage of fifty jobs is one example.

    Args:
        env: only rows of this environment ('production' or 'reproduction'); None for all.
    """
    seen_runs, seen_inc, out = set(), set(), []
    for r in raw:
        if env and r["env"] != env:
            continue
        label = training_label(r)
        if label is None or not isinstance(r["features"], dict):
            continue
        if r["features"].get("version") != FEATURE_VERSION:
            continue
        run_key = (r["job_run_id"], r["error_code"])
        if run_key in seen_runs or (r.get("incident_id") and r["incident_id"] in seen_inc):
            continue
        seen_runs.add(run_key)
        if r.get("incident_id"):
            seen_inc.add(r["incident_id"])
        out.append({**r, "label": label})
    return out


def split(rows: list[dict], share: float = TEST_SHARE) -> tuple[list[dict], list[dict]]:
    """By time, per job: the earlier part of each job's rows trains, the later part tests.
    A job with fewer than three rows trains only. Never a random split."""
    by_job: dict = {}
    for r in sorted(rows, key=lambda r: (r["decided_at"], r["decision_id"])):
        by_job.setdefault(r["job_id"], []).append(r)
    train, test = [], []
    for jr in by_job.values():
        k = len(jr) if len(jr) < 3 else len(jr) - max(1, round(len(jr) * share))
        train += jr[:k]
        test += jr[k:]
    return train, test


def type_gate(rows: list[dict], minimum: int | None = None) -> dict:
    """Say per error type whether there is enough to build on: at least `minimum` outcomes
    (REMEDIATOR_MODEL_MIN_OUTCOMES) with both classes, from MIN_RUNS runs and MIN_JOBS jobs."""
    minimum = config.MODEL_MIN_OUTCOMES if minimum is None else minimum
    out: dict = {}
    for r in rows:
        t = out.setdefault(r["features"]["cat"]["error_code"],
                           {"outcomes": 0, "succeeded": 0, "runs": set(), "jobs": set()})
        t["outcomes"] += 1
        t["succeeded"] += r["label"]
        t["runs"].add(r["job_run_id"])
        t["jobs"].add(r["job_id"])
    return {code: {"outcomes": t["outcomes"], "succeeded": t["succeeded"],
                   "runs": len(t["runs"]), "jobs": len(t["jobs"]),
                   "ok": (t["outcomes"] >= minimum and 0 < t["succeeded"] < t["outcomes"]
                          and len(t["runs"]) >= MIN_RUNS and len(t["jobs"]) >= MIN_JOBS)}
            for code, t in out.items()}


def auc(y: list[int], p: list[float]) -> float | None:
    """The chance that a success scores higher than a failure (ties count half); None when
    one class is missing."""
    pos = [s for s, label in zip(p, y) if label]
    neg = [s for s, label in zip(p, y) if not label]
    if not pos or not neg:
        return None
    wins = sum((a > b) + 0.5 * (a == b) for a in pos for b in neg)
    return round(wins / (len(pos) * len(neg)), 4)


def brier(y: list[int], p: list[float]) -> float | None:
    return round(sum((s - label) ** 2 for s, label in zip(p, y)) / len(y), 4) if y else None


def reliability(y: list[int], p: list[float], bands: int = 5) -> list[dict]:
    """Observed success rate and count per score band: the table thresholds come from."""
    out = []
    for i in range(bands):
        lo, hi = i / bands, (i + 1) / bands
        idx = [j for j, s in enumerate(p) if lo <= s < hi or (i == bands - 1 and s == 1.0)]
        out.append({"band": f"{lo:.1f}-{hi:.1f}", "n": len(idx),
                    "observed": round(sum(y[j] for j in idx) / len(idx), 3) if idx else None,
                    "predicted": round(sum(p[j] for j in idx) / len(idx), 3) if idx else None})
    return out


def _metrics(y: list[int], p: list[float]) -> dict:
    return {"n": len(y), "auc": auc(y, p), "brier": brier(y, p)}


def compare(train: list[dict], test: list[dict], lg: dict | None) -> dict:
    """Score the later block with the baseline, the logistic model, and the references it
    has to beat: 'the rule's action is always accepted' (every score 1), the counts alone
    (the baseline) and Jev's stored scores where there are some."""
    y = [r["label"] for r in test]
    base = fit_baseline(train)
    out = {"test_rows": len(test), "train_rows": len(train),
           "rules_alone": _metrics(y, [1.0] * len(y)),
           "baseline": _metrics(y, [score_baseline(base, r["features"]) for r in test])}
    out["baseline"]["reliability"] = reliability(
        y, [score_baseline(base, r["features"]) for r in test])
    if "workload" in base:
        out["baseline"]["workload_matches"] = sum(
            _workload.match(base, r["features"]) is not None for r in test)
    if lg:
        scores = [score_logistic(lg, r["features"]) for r in test]
        keep = [(label, s) for label, s in zip(y, scores) if s is not None]
        out["logistic"] = {**_metrics([k[0] for k in keep], [k[1] for k in keep]),
                           "unscored": len(test) - len(keep),
                           "reliability": reliability([k[0] for k in keep],
                                                      [k[1] for k in keep])}
        out["baseline_same_rows"] = _metrics(
            [label for label, s in zip(y, scores) if s is not None],
            [score_baseline(base, r["features"]) for r, s in zip(test, scores) if s is not None])
    jev = [(r["label"], r["jev_score"]) for r in test if r.get("jev_score") is not None]
    if jev:
        out["jev"] = _metrics([a for a, _ in jev], [b for _, b in jev])
    return out


def train(raw: list[dict], cut=None, env: str | None = "production",
          minimum: int | None = None, now: datetime.datetime | None = None) -> dict:
    """Build the model data from ledger rows.

    The baseline is always built. The logistic model is built when scikit-learn is
    installed, and kept only when it beats the baseline on the later block by more than
    a margin; otherwise the counts stay the answer.

    Args:
        raw: ledger.model_rows().
        cut: only outcomes observed by then were read (stored, for the record).
        env: the environment trained on; reproduction rows are never mixed into production.
        minimum: outcomes needed per error type (default REMEDIATOR_MODEL_MIN_OUTCOMES).

    Returns:
        The model data (save() writes it); its `evaluation` holds the numbers.

    Raises:
        ModelError: no error type has enough data; the message says how much there is.
    """
    rows = dataset(raw, env)
    gate = type_gate(rows, minimum)
    usable = {c for c, t in gate.items() if t["ok"]}
    if not usable:
        have = ", ".join(f"{c}: {t['outcomes']} outcome(s), {t['runs']} run(s), "
                         f"{t['jobs']} job(s)" for c, t in sorted(gate.items())) or "no rows"
        raise ModelError(
            f"not enough data for any error type (needs {config.MODEL_MIN_OUTCOMES if minimum is None else minimum} "
            f"outcomes of both kinds, {MIN_RUNS} runs and {MIN_JOBS} jobs); have {have}")
    rows = [r for r in rows if r["features"]["cat"]["error_code"] in usable]
    tr, te = split(rows)
    lg = None
    try:
        # the penalty is chosen on the tail of the training block, not on the test
        fit_rows, val = split(tr, 0.25)
        best = None
        for c in (0.1, 1.0, 10.0):
            cand = fit_logistic(fit_rows, c)
            ys = [r["label"] for r in val]
            ps = [score_logistic(cand, r["features"]) for r in val]
            keep = [(y, p) for y, p in zip(ys, ps) if p is not None]
            b = brier([k[0] for k in keep], [k[1] for k in keep]) if keep else 1.0
            if best is None or b < best[0]:
                best = (b, c)
        lg = fit_logistic(tr, best[1]) if best else None
    except ModelError as exc:
        reason = str(exc)
    else:
        reason = None
    evaluation = compare(tr, te, lg) if te else {"test_rows": 0, "train_rows": len(tr)}
    use = "baseline"
    if lg and te:
        lr, bb = evaluation["logistic"]["brier"], evaluation["baseline_same_rows"]["brier"]
        if lr is not None and bb is not None and lr < bb - 0.005:
            use = "logistic"
    evaluation["chosen"] = use
    evaluation["reviewed_actions"] = sum(r.get("verified") is not None for r in rows)
    evaluation["unverified_or_confounded"] = sum(
        (not env or r["env"] == env) and training_label(r) is None for r in raw)
    evaluation["why"] = (reason if lg is None and reason else
                         "the logistic model beat the counts on the later block"
                         if use == "logistic" else
                         "the counts were not beaten on the later block" if lg else
                         "scikit-learn is not installed")
    final = fit_logistic(rows, lg["c"]) if use == "logistic" else None
    base = fit_baseline(rows)
    if "workload" in base:
        evaluation["workload_profiles"] = len(base["workload"])
    data = {"format": WORKLOAD_FORMAT if "workload" in base else FORMAT,
            "feature_version": FEATURE_VERSION,
            "schema_version": SCHEMA_VERSION, "use": use,
            "cut": cut.isoformat() if hasattr(cut, "isoformat") else cut,
            "trained_at": (now or datetime.datetime.now(datetime.timezone.utc)).isoformat(),
            "rows": len(rows), "types": gate, "env": env,
            "baseline": base, "logistic": final,
            "baseline_types": sorted({r["features"]["cat"]["error_code"] for r in rows}),
            "kinds": sorted({r["features"]["cat"]["kind"] for r in rows}),
            "evaluation": evaluation}
    body = json.dumps({k: v for k, v in data.items() if k not in ("trained_at", "evaluation")},
                      sort_keys=True)
    data["version"] = hashlib.sha256(body.encode()).hexdigest()[:12]
    return data


# ---------------------------------------------------------------- explain

def explain(model: Model, top: int = 15) -> dict:
    """Return what the model rests on: the largest weights of the logistic model, and the
    counts of the baseline's types."""
    out: dict = {"version": model.version, "use": model.use, "rows": model.data["rows"],
                 "types": model.types(), "evaluation": model.data["evaluation"]}
    lg = model.data.get("logistic")
    if lg:
        w = sorted(zip(column_names(lg["map"]), lg["coef"]), key=lambda t: -abs(t[1]))[:top]
        out["weights"] = [{"feature": n, "weight": c} for n, c in w]
        out["intercept"] = lg["intercept"]
    base = model.data["baseline"]
    if "workload" in base and model.use == "baseline":
        out["workload"] = base["workload"]
    out["counts"] = sorted(({"cell": json.loads(k), "succeeded": v[0], "outcomes": v[1]}
                            for k, v in base["cells"].items() if json.loads(k)[0] != "cell"),
                           key=lambda c: c["cell"])
    return out


def contributions(model: Model, f: dict, top: int = 10) -> list[dict]:
    """Return what moved one candidate's score: weight times value for each column."""
    lg = model.data.get("logistic")
    if not lg:
        return []
    x = encode(f, lg["map"])
    if x is None:
        return []
    parts = [(n, w * v) for n, w, v in zip(column_names(lg["map"]), lg["coef"], x) if w * v]
    return [{"feature": n, "contribution": round(c, 4)}
            for n, c in sorted(parts, key=lambda t: -abs(t[1]))[:top]]


# ---------------------------------------------------------------- in the judgment

def score_shadow(conn, ledger, stored: list[dict], features_for, as_of, policy: dict | None,
                 log=print, mdl: Model | None = None, scores: dict | None = None) -> str | None:
    """Store the model's judgment of every eligible candidate, with its features. Never
    raises. Without a model, or where it has none to give, the row says `no_model`: the
    features are kept all the same. Return the version actually used by this call.

    Args:
        stored: the stored candidates, with candidate_id, in position order.
        features_for: candidate -> features() output.
        mdl: the model; loaded from REMEDIATOR_MODEL_DIR when left out.
        scores: when a dict is given, filled with {candidate_id: score or None} of every
            eligible candidate (promotion.gate reads it).
    """
    try:
        mdl = mdl or load()
        version = mdl.version if mdl else "none"
        for c in stored:
            if not c["eligible"]:
                continue
            seen = ledger.get_judgment(conn, c["candidate_id"], JUDGE, version, FEATURE_VERSION)
            if seen:
                if scores is not None:
                    scores[c["candidate_id"]] = seen["score"] if seen["status"] == "ok" else None
                continue
            f = features_for(c)
            s = mdl.score(f) if mdl else None
            ledger.store_judgment(conn, c["candidate_id"], {
                "judge": JUDGE, "judge_version": version, "prompt_version": FEATURE_VERSION,
                "policy_id": policy["policy_id"] if policy else None,
                "score": round(s, 4) if s is not None else None,
                "status": "ok" if s is not None else "no_model",
                "context": {"model": version, "scorer": mdl.use if mdl else None},
                "context_as_of": as_of, "features": f})
            if scores is not None:
                scores[c["candidate_id"]] = round(s, 4) if s is not None else None
            log(f"model (shadow): candidate {c['position']} {c['kind']} -> "
                f"{round(s, 3) if s is not None else 'no_model'}")
        return version if mdl else None
    except Exception as exc:               # noqa: BLE001 - a judge never breaks a judgment
        log(f"model (shadow): skipped, the rule's answer stands - {type(exc).__name__}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
