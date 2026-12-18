"""GHALogs (Zenodo 10154920): GitHub Actions workflow runs of public repositories.

Question it answers: when a CI run failed and somebody ran it again (GitHub's `run_attempt`
goes up on the same run), did the re-run help? That is the public-data analogue of the
remediator's re-run judgment, with a different failure mix (build and test failures, not
batch jobs): the base rate of "a re-run succeeded" and how it differs by event and by
language. It does not read the logs (142 GB) -- only the run metadata (`runs.json.gz`) and,
for the language of a repository, `repositories.json.gz` when present.

No label of the cause exists here, so nothing about the classifier is measured on it; the
number is the share of failed attempts whose next attempt of the same run succeeded, which
is the bar a rule that says "re-run" has to beat. Held-out: by repository (a stable hash).
The file is read as a stream and may be cut short (a partial download is a sample of the
first repositories, not a random one -- said in the output).
"""
from __future__ import annotations

import collections
import gzip
import json
import os
import zlib

from remediator.public_eval import evaluate

JVM = {"Java", "Kotlin", "Scala", "Groovy", "Clojure"}
PY = {"Python", "Jupyter Notebook"}
DATA = {"Jupyter Notebook", "R", "Julia", "SQL", "Python", "Scala"}


def _final(repo: str) -> bool:
    return zlib.crc32(repo.encode()) % 100 < 35


def _stream(path: str):
    """Rows of a possibly truncated gzip of JSON lines."""
    try:
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    yield json.loads(line)
                except ValueError:
                    return          # the cut-off last line
    except (EOFError, OSError):
        return


def languages(path: str) -> dict[str, str]:
    p = os.path.join(path, "repositories.json.gz")
    out = {}
    if os.path.exists(p):
        for r in _stream(p):
            name = r.get("_id") or (r.get("repo") or {}).get("name")
            lang = (r.get("repo") or {}).get("mainLanguage")
            if name:
                out[name] = lang or ""
    return out


def report(path: str, split: str = "dev", limit: int | None = None) -> dict:
    """Two public-data answers to "did a re-run help":

    * `run_attempt`: the dataset keeps one record per run, the last attempt, with the number
      of attempts so far. A run with `run_attempt` above 1 was run again by somebody; its
      conclusion is the last attempt's. Of those, the share that ended in success, against
      the share of first-and-only attempts that did (a run again was usually one that
      failed, so the base rate is the failed-first share, shown too).
    * same commit: runs of one workflow on one commit, in time order; where the first one
      failed, did the next run on that commit succeed?
    """
    lang = languages(path)
    runs = []
    n = 0
    for r in _stream(os.path.join(path, "runs.json.gz")):
        repo = r.get("repository_name") or ""
        if _final(repo) != (split == "final"):
            continue
        m = r.get("metadata") or {}
        if m.get("status") != "completed":
            continue
        runs.append((repo, r.get("workflow_path"), m.get("head_sha"), m.get("created_at") or "",
                     int(r.get("run_attempt") or 1), m.get("conclusion") or "", m.get("event") or "",
                     lang.get(repo, "")))
        n += 1
        if limit and n >= limit:
            break

    def groups(row):
        lg = row[7]
        return ["all languages"] + (["JVM"] if lg in JVM else []) + (["Python"] if lg in PY else [])

    again = collections.defaultdict(lambda: [0, 0])          # group -> [runs again, ended success]
    by_attempts = collections.defaultdict(lambda: [0, 0])
    by_event = collections.defaultdict(lambda: [0, 0])
    first = collections.defaultdict(lambda: [0, 0])          # only attempt: [runs, success]
    for row in runs:
        ok = row[5] == "success"
        if row[4] > 1:
            for g in groups(row):
                again[g][0] += 1
                again[g][1] += ok
            by_attempts["2" if row[4] == 2 else "3" if row[4] == 3 else "4+"][0] += 1
            by_attempts["2" if row[4] == 2 else "3" if row[4] == 3 else "4+"][1] += ok
            by_event[row[6]][0] += 1
            by_event[row[6]][1] += ok
        else:
            for g in groups(row):
                first[g][0] += 1
                first[g][1] += ok
    commits = collections.defaultdict(list)
    for row in runs:
        if row[2]:
            commits[(row[0], row[1], row[2])].append(row)
    same = collections.defaultdict(lambda: [0, 0])          # group -> [first failed with a next, next succeeded]
    for rows_ in commits.values():
        rows_.sort(key=lambda x: x[3])
        for a_, b_ in zip(rows_, rows_[1:]):
            if a_[5] == "failure" and a_[4] == 1:
                for g in groups(a_):
                    same[g][0] += 1
                    same[g][1] += b_[5] == "success"
                break
    sh = evaluate.share
    return {
        "runs": len(runs), "failed_runs": sum(r[5] == "failure" for r in runs),
        "run_again": {g: sh(v[1], v[0]) for g, v in again.items()},
        "run_once": {g: sh(v[1], v[0]) for g, v in first.items()},
        "by_attempts": {k: sh(v[1], v[0]) for k, v in sorted(by_attempts.items())},
        "by_event": {e: sh(v[1], v[0]) for e, v in sorted(by_event.items(), key=lambda kv: -kv[1][0])[:6]},
        "same_commit_next_succeeded": {g: sh(v[1], v[0]) for g, v in same.items()},
        "languages_known": bool(lang),
    }


def render(r: dict) -> str:
    def f(x):
        return f"{x['p']} ({x['k']}/{x['n']}, 95% {x['ci95']})" if x["n"] else "none"
    L = [f"GHALogs ({r['split']}): {r['runs']} completed runs, {r['failed_runs']} ended in failure",
         "a run that somebody ran again (run_attempt > 1) ended in success, by group:"]
    for g, v in r["run_again"].items():
        L.append(f"  {g:<16} {f(v)}   (runs never run again: {f(r['run_once'].get(g, {'p': None, 'k': 0, 'n': 0, 'ci95': None}))})")
    L.append("by number of attempts: " + "; ".join(f"{k}: {f(v)}" for k, v in r["by_attempts"].items()))
    L.append("by event: " + "; ".join(f"{k}: {f(v)}" for k, v in r["by_event"].items()))
    L.append("a first run that failed, the next run on the same commit and workflow succeeded:")
    for g, v in r["same_commit_next_succeeded"].items():
        L.append(f"  {g:<16} {f(v)}")
    L.append("(a sample: the first part of runs.json.gz, not random; languages from repositories.json.gz)")
    return "\n".join(L)
