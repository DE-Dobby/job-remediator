"""Loghub-2.0 and GHALogs readers on tiny made-up files in the same layout."""
import csv
import gzip
import json
import os

from remediator.public_eval import ghalogs, loghub2


def _loghub(tmp_path):
    d = tmp_path / "Hadoop" / "Hadoop"
    d.mkdir(parents=True)
    lines = [
        "2015-10-17 15:37:56,547 INFO [main] started",
        "2015-10-17 15:37:57,000 ERROR [main] Something odd happened here",
        "2015-10-17 15:37:58,000 WARN [main] No space left on device",
    ]
    (d / "Hadoop_full.log").write_text("\n".join(lines) + "\n")
    with open(d / "Hadoop_full.log_structured.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["LineId", "Content", "EventId", "EventTemplate"])
        for i, e in enumerate(("E1", "E2", "E3"), 1):
            w.writerow([i, "x", e, f"t{i}"])
    with open(d / "Hadoop_full.log_templates.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["EventId", "EventTemplate", "Occurrences"])
        for i, e in enumerate(("E1", "E2", "E3"), 1):
            w.writerow([e, f"t{i}", 1])


def test_loghub2_counts_only_warnings_and_errors_and_splits_by_template(tmp_path):
    _loghub(tmp_path)
    seen = 0
    for split in ("dev", "final"):
        r = loghub2.system_report(str(tmp_path), "Hadoop", split)
        seen += r["warn_or_error_lines"]
        assert r["recognised_lines"]["n"] == r["warn_or_error_lines"]
    assert seen == 2                      # every severe line is in exactly one split


def test_loghub2_a_missing_system_is_skipped(tmp_path):
    assert loghub2.system_report(str(tmp_path), "Spark", "dev") is None


def _gha(tmp_path, rows):
    with gzip.open(tmp_path / "runs.json.gz", "wt") as f:
        for repo, run, att, concl, sha, at in rows:
            f.write(json.dumps({"repository_name": repo, "workflow_path": "w.yml",
                                "run_number": run, "run_attempt": att,
                                "metadata": {"status": "completed", "conclusion": concl,
                                             "event": "push", "head_sha": sha,
                                             "created_at": at}}) + "\n")


def test_ghalogs_runs_that_were_run_again_and_the_next_run_on_the_same_commit(tmp_path):
    rows = []
    for i in range(40):
        repo = f"o/r{i}"
        # run 1: run again once (attempt 2), ended success for even i
        rows.append((repo, 1, 2, "success" if i % 2 == 0 else "failure", "a", "2023-01-01T00:00:00Z"))
        # run 2: never run again, success
        rows.append((repo, 2, 1, "success", "b", "2023-01-02T00:00:00Z"))
        # run 3 failed on commit c, run 4 on the same commit succeeded
        rows.append((repo, 3, 1, "failure", "c", "2023-01-03T00:00:00Z"))
        rows.append((repo, 4, 1, "success", "c", "2023-01-03T01:00:00Z"))
    _gha(tmp_path, rows)
    both = [ghalogs.report(str(tmp_path), s) for s in ("dev", "final")]
    again = [b["run_again"]["all languages"] for b in both]
    assert (sum(x["k"] for x in again), sum(x["n"] for x in again)) == (20, 40)
    same = [b["same_commit_next_succeeded"]["all languages"] for b in both]
    assert (sum(x["k"] for x in same), sum(x["n"] for x in same)) == (40, 40)
    assert sum(b["runs"] for b in both) == 160


def test_ghalogs_reads_a_truncated_gzip_as_far_as_it_goes(tmp_path):
    _gha(tmp_path, [("o/r", i, 1, "failure", f"s{i}", "2023-01-01T00:00:00Z") for i in range(2000)])
    p = tmp_path / "runs.json.gz"
    p.write_bytes(p.read_bytes()[:-30])
    r = ghalogs.report(str(tmp_path), "dev")
    r2 = ghalogs.report(str(tmp_path), "final")
    assert r["runs"] + r2["runs"] > 0
