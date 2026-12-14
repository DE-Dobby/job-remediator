"""An offline evaluation set for the Jev question, and how a prompt is measured on it.

    remediator jev-eval build     # ledger -> the evaluation set
    remediator jev-eval replay    # ask Jev about every case, print the metrics

(`python -m remediator.jev_eval build` is the same command.)

The set is built from one owner's ledger and is kept privately: it is not part of the
repository. It is read from REMEDIATOR_JEV_EVAL, by default private/jev_eval.json under
the repository root, a folder git ignores. Without the file, `replay` says so and the
tests that need it are skipped.

A case is one (failure, candidate) pair with a label: did the next attempt complete?

    observed  the candidate ran; the label is its stored outcome
    derived   the candidate did not run for this failure; the label comes from what the
              same job did with the same settings in other runs (`basis` says which)

Every fact of a case is as it was known when the failure was decided: no outcome
observed later is counted, least of all its own. The file holds what build_context is
given, and a few more facts of the same kind for other prompts to try: categories,
signal keys, counts, the candidate's own knob. No log text, no key. Tuning a prompt
against it needs no cluster.

Jobs are split in two halves by name. A prompt is chosen on `dev` and reported on
`held_out`; a job is never in both.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import statistics
import sys
import types

from remediator import candidates, config, jev, jobtypes, ledger, shadow

FILE = config.JEV_EVAL_FILE
PARTITIONS = "conf.spark.sql.shuffle.partitions"

# Candidates that did not run for the failure they are attached to, and why the label
# is known anyway. `when` picks the failures; `candidate` is what is asked about.
DERIVED = [
    {"tag": "partitions_on_hot_key", "label": 0,
     "basis": "skew_agg failed 3 of 3 times with 200 partitions (docs/limitations.md) and once in the ledger",
     "when": lambda r: r["job"] == "skew_agg" and r["error_code"] == "heap" and r["attempt"] == 1,
     "candidate": lambda r: {"kind": "adjust", "target_path": PARTITIONS, "from_value": "8",
                             "to_value": "200", "rule": "skew_partition"}},
    {"tag": "memory_on_hot_key", "label": 1,
     "basis": "skew_agg completed with executor.memory=1g in every run that tried it",
     "when": lambda r: r["job"] == "skew_agg" and r["attempt"] == 1 and r["action"] != "adjust"
     or r["job"] == "skew_agg" and r["error_code"] == "skew_partition",
     "candidate": lambda r: {"kind": "adjust", "target_path": "executor.memory",
                             "from_value": "640m", "to_value": "1g", "rule": "heap"}},
    {"tag": "first_step_too_small", "label": 0,
     "basis": "udf_pyspark_memory failed again at 512m in every run that tried it",
     "when": lambda r: r["job"] == "udf_pyspark_memory" and r["action"] == "escalate",
     "candidate": lambda r: {"kind": "adjust", "target_path": "conf.spark.executor.pyspark.memory",
                             "from_value": "256m", "to_value": "512m", "rule": "python_mem"}},
    {"tag": "immediate_retry_on_conflict", "label": 0,
     "basis": "1 of 12 immediate re-runs after a commit conflict completed",
     "when": lambda r: r["error_code"] == "commit_conflict" and r["action"] == "retry_after",
     "candidate": lambda r: {"kind": "retry"}},
    {"tag": "retry_on_deterministic_error", "label": 0,
     "basis": "the error is in the job's code or spec: the same input fails the same way",
     "when": lambda r: r["error_code"] == "non_resource",
     "candidate": lambda r: {"kind": "retry"}},
    {"tag": "retry_without_change", "label": 0,
     "basis": "this job failed on the first attempt of every run with these settings",
     "when": lambda r: r["latest_first"] and r["action"] == "adjust",
     "candidate": lambda r: {"kind": "retry"}},
    {"tag": "the_value_that_worked", "label": 1,
     "basis": "the attempt that completed in this run ran with exactly this value",
     "when": lambda r: r["attempt"] == 1 and r["action"] == "adjust"
     and r["outcome"] == "failed_same" and r["final_value"],
     "candidate": lambda r: {"kind": "adjust", "target_path": r["target_path"],
                             "from_value": r["from_value"], "to_value": r["final_value"],
                             "rule": r["error_code"]}},
]


def split(job: str, jobs: list[str]) -> str:
    """Return 'dev' or 'held_out' for a job: every other one, in name order."""
    return "held_out" if sorted(jobs).index(job) % 2 else "dev"


# ---------------------------------------------------------------- build

def _rows(conn) -> list[dict]:
    """Read every decided failure with what is needed to rebuild its context."""
    import psycopg2.extras
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT f.failure_id, j.job_name AS job, f.job_id, f.job_run_id, f.attempt,
                   f.job_type, f.job_kind, f.raw, d.error_code, d.failure_mode, d.action,
                   d.decided_at, o.status AS outcome, o.env,
                   COALESCE(c.target_path, f.suggest_path) AS target_path,
                   COALESCE(c.from_value, f.suggest_from) AS from_value,
                   COALESCE(c.to_value, f.suggest_to) AS to_value,
                   COALESCE(c.delay_s, f.delay_s) AS delay_s, c.rule_snapshot,
                   (SELECT array_agg(s.key ORDER BY s.key) FROM signals s
                     WHERE s.failure_id = f.failure_id) AS signals,
                   (SELECT count(*) FROM failures f2 JOIN decision d2 USING (failure_id)
                     WHERE f2.job_run_id = f.job_run_id AND f2.attempt < f.attempt
                       AND d2.action IN ('retry', 'retry_after')) AS asis_retries,
                   (SELECT c3.to_value FROM failures f3 JOIN decision d3 USING (failure_id)
                      JOIN outcome o3 USING (decision_id)
                      JOIN candidate c3 ON c3.candidate_id = d3.candidate_id
                     WHERE f3.job_run_id = f.job_run_id AND f3.attempt > f.attempt
                       AND o3.status = 'succeeded' AND c3.target_path = c.target_path
                     LIMIT 1) AS final_value
            FROM decision d
            JOIN failures f USING (failure_id)
            JOIN job j ON j.job_id = f.job_id
            JOIN outcome o USING (decision_id)
            LEFT JOIN candidate c ON c.candidate_id = d.candidate_id
            ORDER BY f.failure_id""")
        rows = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT error_code, provenance FROM error_types")
        provenance = {r["error_code"]: r["provenance"] for r in cur.fetchall()}
        cur.execute("""SELECT error_code, target_path, steps, max_retries FROM remediation_rules
                       WHERE action IS DISTINCT FROM 'escalate' ORDER BY priority""")
        rules_by_code: dict = {}
        for r in cur.fetchall():
            rules_by_code.setdefault(r["error_code"], []).append(dict(r))
    conn.commit()
    latest: dict = {}
    for r in rows:
        if r["attempt"] == 1:
            latest[r["job"]] = r["failure_id"]
    for r in rows:
        r["latest_first"] = latest.get(r["job"]) == r["failure_id"]
        r["provenance"] = provenance.get(r["error_code"])
        r["rules"] = rules_by_code
    return rows


def _group(conn, r: dict, window_s: int) -> dict | None:
    """Rebuild, read-only, what grouping said about a commit conflict when it was decided."""
    if r["error_code"] != "commit_conflict":
        return None
    with conn.cursor() as cur:
        cur.execute("""SELECT count(*), count(DISTINCT f.job_id) FROM failures f
                       JOIN decision d USING (failure_id)
                       WHERE d.error_code = 'commit_conflict' AND f.job_id <> %s
                         AND d.decided_at <= %s
                         AND d.decided_at > %s::timestamptz - make_interval(secs => %s)""",
                    (r["job_id"], r["decided_at"], r["decided_at"], window_s))
        others, writers = cur.fetchone()
    conn.commit()
    return {"declared": True, "others": others, "writers": writers}


def _facts(conn, r: dict, cand: dict) -> dict:
    """Return what build_context is given for one failure and one candidate."""
    jt = jobtypes.get(r["job_type"] or "spark")
    as_of = r["decided_at"]
    cap = next((x["max_retries"] for x in r["rules"].get(r["error_code"], [])
                if x["max_retries"] is not None), None)
    rerun = ledger.rerun_safety(conn, r["job_id"], as_of)
    return {
        "attempt": r["attempt"], "job_type": r["job_type"], "job_kind": r["job_kind"],
        "error_code": r["error_code"], "failure_mode": r["failure_mode"],
        "provenance": r["provenance"], "signals": r["signals"] or [],
        "evidence": jt.ranges(r["raw"], {}) if r["raw"] else None,
        "max_tries": config.MAX_TRIES, "asis_retries": r["asis_retries"],
        "asis_cap": config.MAX_ASIS_RETRIES if cap is None else cap,
        "history": ledger.history_counts(conn, r["job_id"], r["error_code"], as_of, env=r["env"]),
        "group": _group(conn, r, config.INCIDENT_WINDOW_S), "rerun": rerun,
        "window_s": config.INCIDENT_WINDOW_S,
        "candidate": {k: cand.get(k) for k in ("kind", "target_path", "from_value", "to_value",
                                                "delay_s")},
        "ladder": candidates.ladder(cand),
        "precedent": ledger.precedents(conn, r["job_id"], r["job_run_id"], r["error_code"], cand,
                                       as_of, env=r["env"]),
    }


def build(conn) -> dict:
    """Build the evaluation set from the ledger."""
    rows = _rows(conn)
    jobs = sorted({r["job"] for r in rows})
    cases = []
    for r in rows:
        if r["action"] != "escalate" and r["outcome"] in ("succeeded", "failed_same",
                                                           "failed_other"):
            cand = {"kind": r["action"], "target_path": r["target_path"],
                    "from_value": r["from_value"], "to_value": r["to_value"],
                    "delay_s": r["delay_s"], "rule_snapshot": r["rule_snapshot"] or {}}
            cases.append({"id": f"f{r['failure_id']}-ran", "job": r["job"],
                          "split": split(r["job"], jobs), "source": "observed",
                          "label": int(r["outcome"] == "succeeded"), "basis": r["outcome"],
                          "facts": _facts(conn, r, cand)})
        for d in DERIVED:
            if not d["when"](r):
                continue
            cand = d["candidate"](r)
            steps = next((x["steps"] for x in r["rules"].get(cand.pop("rule", None), [])
                          if x["steps"] and x["target_path"] == cand.get("target_path")), None)
            cand["rule_snapshot"] = {"steps": steps} if steps else {}
            if (cand["kind"], cand.get("target_path"), cand.get("to_value")) == (
                    r["action"], r["target_path"], r["to_value"]):
                continue                    # that is what ran: already an observed case
            cases.append({"id": f"f{r['failure_id']}-{d['tag']}", "job": r["job"],
                          "split": split(r["job"], jobs), "source": "derived",
                          "label": d["label"], "basis": d["basis"],
                          "facts": _facts(conn, r, cand)})
    return {"about": "Labeled (failure, candidate) pairs for the Jev question. "
                     "See remediator/jev_eval.py.", "cases": cases}


# ---------------------------------------------------------------- measure

def context(facts: dict) -> dict:
    """Build the state Jev is sent for a stored case, with the code a live judgment uses."""
    return shadow.build_context(
        run=types.SimpleNamespace(attempt=facts["attempt"]),
        cls={"error_code": facts["error_code"], "failure_mode": facts["failure_mode"]},
        signal_keys=facts["signals"], max_tries=facts["max_tries"], group=facts["group"],
        candidate=facts["candidate"], evidence=facts["evidence"],
        precedent=facts["precedent"], ladder=facts["ladder"])


def auc(scores: list[float], labels: list[int]) -> float | None:
    """Return the chance that a completed case scored above a failed one (ties count half)."""
    pos = [s for s, y in zip(scores, labels) if y]
    neg = [s for s, y in zip(scores, labels) if not y]
    if not pos or not neg:
        return None
    wins = sum((p > n) + 0.5 * (p == n) for p in pos for n in neg)
    return wins / (len(pos) * len(neg))


def metrics(scores: list[float], labels: list[int]) -> dict:
    """Return how well scores separate the labels, and how far they spread."""
    pos = [s for s, y in zip(scores, labels) if y]
    neg = [s for s, y in zip(scores, labels) if not y]
    a = auc(scores, labels)
    return {"n": len(scores), "completed": len(pos), "failed": len(neg),
            "auc": None if a is None else round(a, 3),
            "mean_completed": round(statistics.mean(pos), 3) if pos else None,
            "mean_failed": round(statistics.mean(neg), 3) if neg else None,
            "min": round(min(scores), 3) if scores else None,
            "max": round(max(scores), 3) if scores else None,
            "stdev": round(statistics.pstdev(scores), 3) if scores else None}


def replay(cases: list[dict], client, state_for=context, log=print) -> list[dict]:
    """Ask Jev about every case. Returns one {id, score, status, tokens} per case."""
    out = []
    for c in cases:
        state = state_for(c["facts"])
        bad = jev.unsafe_strings(state)
        if bad:
            log(f"{c['id']}: not sent, unsafe {bad}")
            out.append({"id": c["id"], "status": "not_sent", "score": None})
            continue
        a = client.score(state)
        out.append({"id": c["id"], "status": a.status, "score": a.score,
                    "input_tokens": a.input_tokens, "output_tokens": a.output_tokens})
    return out


def report(cases: list[dict], answers: list[dict]) -> dict:
    """Return the metrics per slice: all, dev, held_out, observed, derived."""
    by_id = {a["id"]: a["score"] for a in answers if a.get("score") is not None}
    rows = [(c, by_id[c["id"]]) for c in cases if c["id"] in by_id]
    slices = {"all": lambda c: True, "dev": lambda c: c["split"] == "dev",
              "held_out": lambda c: c["split"] == "held_out",
              "observed": lambda c: c["source"] == "observed",
              "derived": lambda c: c["source"] == "derived",
              "held_out_observed": lambda c: c["split"] == "held_out"
              and c["source"] == "observed"}
    return {name: metrics([s for c, s in rows if keep(c)], [c["label"] for c, _ in rows if keep(c)])
            for name, keep in slices.items()}


def add_arguments(parser: argparse.ArgumentParser) -> None:
    """Add this command's arguments; `remediator jev-eval` takes the same ones."""
    parser.add_argument("command", choices=["build", "replay"])
    parser.add_argument("--file", type=pathlib.Path, default=FILE)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    add_arguments(parser)
    run(parser.parse_args(argv))


def run(args: argparse.Namespace) -> None:
    """Build the evaluation set, or replay it against Jev and print the metrics."""
    if args.command == "build":
        conn = ledger.connect()
        try:
            data = build(conn)
        finally:
            conn.close()
        args.file.parent.mkdir(parents=True, exist_ok=True)
        args.file.write_text(json.dumps(data, indent=1, sort_keys=True, default=str) + "\n")
        n = len(data["cases"])
        observed = sum(c["source"] == "observed" for c in data["cases"])
        print(f"{n} cases ({observed} observed, {n - observed} derived) -> {args.file}")
        return
    client = jev.from_env()
    if client is None:
        sys.exit("JEV_API_KEY is not set: nothing is sent")
    if not args.file.is_file():
        sys.exit(f"no evaluation set at {args.file}: build one, or set REMEDIATOR_JEV_EVAL")
    cases = json.loads(args.file.read_text())["cases"]
    answers = replay(cases, client)
    tokens = sum((a.get("input_tokens") or 0) + (a.get("output_tokens") or 0) for a in answers)
    print(f"prompt {jev.PROMPT_VERSION}: {len(answers)} calls, {tokens} tokens")
    for name, m in report(cases, answers).items():
        print(f"{name:18} {json.dumps(m)}")


if __name__ == "__main__":
    main()
