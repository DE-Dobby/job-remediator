"""`remediator eval public`: the loaders and metrics, on tiny synthetic traces (no data files)."""
import gzip
import json

import pytest

from remediator import cli
from remediator.public_eval import evaluate, judge, traces


def A(group, n, outcome, end, text="", label=None, machine="m1", dataset="hadoop", app="app", meta=None):
    return traces.Attempt(dataset, group, n, end - 10, end, outcome, machine, text, label, app, meta)


def test_yarn_wording_of_a_lost_node_and_a_full_disk_is_classified():
    # a lost node alone is not read as an executor timeout: the old process may still write
    assert judge.judge("Container released on a *lost* node")["error_code"] == "node_lost"
    assert judge.judge("Container released on a *lost* node")["allow"] is False
    assert judge.judge("Error: java.io.IOException: There is not enough space on the disk"
                       )["error_code"] == "disk_space"
    assert judge.judge("java.net.ConnectException: Connection refused"
                       )["error_code"] == "network_transient"
    assert judge.judge("something odd")["error_code"] == "unknown"
    assert judge.judge("something odd")["allow"] is False


def test_google_eviction_is_pod_evicted_and_a_plain_failure_is_unknown():
    ev = A("g/1", 0, "failed", 100, dataset="google", meta={"end_event": "EVICT"})
    fail = A("g/2", 0, "failed", 100, dataset="google", meta={"end_event": "FAIL"})
    assert judge.judge_attempt(ev)["error_code"] == "pod_evicted"
    assert judge.judge_attempt(fail)["error_code"] == "unknown"


def test_classification_counts_unmappable_labels_and_never_hides_them():
    rows = evaluate.classify([
        A("a/1", 0, "failed", 1, "org.apache.hadoop.net.ConnectTimeoutException: 20000 millis timeout",
          "machine_down"),
        A("a/2", 0, "failed", 2, "java.io.IOException: There is not enough space on the disk",
          "machine_down"),                                  # wrong type for the label
        A("a/3", 0, "failed", 3, "nothing known", "disk_full"),
        A("a/4", 0, "failed", 4, "org.apache.hadoop.net.ConnectTimeoutException: x", "normal"),
        A("a/5", 0, "success", 5, "", "disk_full")])        # not a failure: not judged
    rep = evaluate.classification_report(rows)
    assert (rep["n_failed"], rep["n_mapped"], rep["excluded"]) == (4, 3, {"normal": 1})
    assert rep["accuracy_over_mapped"]["k"] == 1 and rep["accuracy_over_mapped"]["n"] == 3
    assert rep["unknown_rate"]["k"] == 1
    assert rep["per_type_precision"]["network_transient"]["p"] == 1.0
    assert rep["per_type_precision"]["disk_space"]["p"] == 0.0
    assert rep["per_label"]["disk_full"]["recall"]["k"] == 0


def test_decision_points_skip_a_failure_with_no_next_attempt_and_a_killed_next():
    atts = [A("t1", 0, "failed", 10), A("t1", 1, "success", 20),
            A("t2", 0, "failed", 11), A("t2", 1, "failed", 21), A("t2", 2, "failed", 31),
            A("t3", 0, "failed", 12), A("t3", 1, "killed", 22)]
    pts = evaluate.decision_points(atts)
    assert [(p["a"].group, p["a"].n, p["y"]) for p in pts] == [("t1", 0, 1), ("t2", 0, 0), ("t2", 1, 0)]
    assert all(p["same"] for p in pts if not p["y"])


def test_the_rules_answer_stops_at_the_products_retry_cap():
    from remediator import config
    atts = [A("t", i, "failed", 10 + i, "java.net.ConnectException: Connection refused") for i in range(5)]
    atts.append(A("t", 5, "success", 99))
    allow = [p["allow"] for p in evaluate.decision_points(atts)]
    assert allow == [i < config.MAX_ASIS_RETRIES for i in range(5)]


def test_rerun_report_scores_every_policy_on_the_same_later_rows():
    atts = []
    for i in range(200):
        ok = i % 2 == 0
        atts += [A(f"t{i}", 0, "failed", 100 + i, "java.net.ConnectException: Connection refused",
                   machine=f"m{i % 3}"),
                 A(f"t{i}", 1, "success" if ok else "failed", 100 + i + 5, machine=f"m{i % 3}")]
    pts = evaluate.decision_points(atts)
    rep = evaluate.rerun_report(pts, atts, "dev")
    assert rep["n_train"] == 120 and rep["n_eval"] == 40
    names = {p["policy"] for p in rep["policies"]}
    assert {"fixed_retry", "always_escalate", "rules", "track_record"} <= names
    try:
        import sklearn  # noqa: F401  # the logistic model needs the `model` extra
    except ImportError:
        assert "small_model" not in names and "model_error" in rep
    else:
        assert {"small_model", "rules_and_model"} <= names
    esc = next(p for p in rep["policies"] if p["policy"] == "always_escalate")
    assert esc["allowed"]["k"] == 0 and esc["precision"]["n"] == 0
    for p in rep["policies"]:
        assert p["allowed"]["n"] == 40                       # the same rows for everyone


def test_the_model_never_sees_the_future():
    atts = []
    for i in range(50):
        atts += [A(f"t{i}", 0, "failed", 100 + i * 10, machine="m"),
                 A(f"t{i}", 1, "success" if i % 2 else "failed", 105 + i * 10, machine="m")]
    track = evaluate.Track(atts)
    assert track.machine("m", 100) == (0, 0)
    n, failed = track.machine("m", 125)                     # five attempts ended before 125, four of them failed
    assert (n, failed) == (5, 4)


def test_wilson_interval_brackets_the_share():
    s = evaluate.share(3, 10)
    assert s["p"] == 0.3 and s["ci95"][0] < 0.3 < s["ci95"][1]
    assert evaluate.share(0, 0) == {"k": 0, "n": 0, "p": None, "ci95": None}


def test_hadoop_loader_reads_attempts_labels_and_diagnostics(tmp_path):
    (tmp_path / "abnormal_label.txt").write_text(
        "### WordCount\nNormal:\n+ application_1_0001\n\nMachine down:\n+ application_1_0002\n")
    for app, fault in (("application_1_0001", False), ("application_1_0002", True)):
        d = tmp_path / app
        d.mkdir()
        a = f"attempt_{app[12:]}_m_000000"
        lines = [f"2015-10-17 21:00:00,000 INFO x: {a}_0 TaskAttempt Transitioned from ASSIGNED to RUNNING",
                 f"2015-10-17 21:00:01,000 INFO x: TaskAttempt: [{a}_0] using containerId: [container_x on NM: [host1:1]"]
        if fault:
            lines += [f"2015-10-17 21:00:05,000 INFO x: Diagnostics report from {a}_0: Container released on a *lost* node",
                      f"2015-10-17 21:00:05,000 INFO x: {a}_0 TaskAttempt Transitioned from RUNNING to KILLED",
                      f"2015-10-17 21:00:06,000 INFO x: {a}_1 TaskAttempt Transitioned from ASSIGNED to RUNNING",
                      f"2015-10-17 21:00:09,000 INFO x: {a}_1 TaskAttempt Transitioned from RUNNING to SUCCEEDED"]
        else:
            lines += [f"2015-10-17 21:00:05,000 INFO x: {a}_0 TaskAttempt Transitioned from RUNNING to SUCCEEDED"]
        (d / f"container_{app[12:]}_01_000001.log").write_text("\n".join(lines) + "\n")
    got = traces.hadoop(str(tmp_path))
    assert [(x.group.split("/")[1], x.n, x.outcome, x.label, x.machine) for x in got] == [
        ("m_000000", 0, "success", "normal", "host1"),
        ("m_000000", 0, "failed", "machine_down", "host1"),
        ("m_000000", 1, "success", "machine_down", None)]
    failed = [x for x in got if x.outcome == "failed"]
    assert len(failed) == 1 and "lost* node" in failed[0].text


def test_philly_and_google_loaders(tmp_path):
    job = {"status": "Pass", "jobid": "j1", "vc": "v", "user": "u", "submitted_time": "2017-10-07 01:00:00",
           "attempts": [{"start_time": "2017-10-07 01:00:10", "end_time": "2017-10-07 01:01:00",
                         "detail": [{"ip": "m1", "gpus": ["gpu0", "gpu1"]}]},
                        {"start_time": "2017-10-07 01:02:00", "end_time": "2017-10-07 02:00:00",
                         "detail": [{"ip": "m2", "gpus": ["gpu0"]}]}]}
    (tmp_path / "cluster_job_log").write_text(json.dumps([job]))
    got = traces.philly(str(tmp_path))
    assert [(a.outcome, a.machine, a.meta["gpus"]) for a in got] == [("failed", "m1", 2), ("success", "m2", 1)]
    g = tmp_path / "task_events"
    g.mkdir()
    rows = ["1000000,,7,0,,0,,0,4,0.1,0.1,0,0", "2000000,,7,0,m9,1,,0,4,0.1,0.1,0,0",
            "3000000,,7,0,m9,2,,0,4,0.1,0.1,0,0", "4000000,,7,0,m8,1,,0,4,0.1,0.1,0,0",
            "9000000,,7,0,m8,4,,0,4,0.1,0.1,0,0"]
    with gzip.open(g / "part-0.csv.gz", "wt") as f:
        f.write("\n".join(rows) + "\n")
    got = traces.google(str(tmp_path))
    assert [(a.outcome, a.meta["end_event"], a.machine) for a in got] == [
        ("failed", "EVICT", "m9"), ("success", "FINISH", "m8")]


def test_the_eval_command_is_registered(capsys):
    with pytest.raises(SystemExit):
        cli.main(["eval", "public"])                        # --dataset and --path are required


# ------------------------------------------------------------------ catalog and corpus

def test_catalog_expectations_and_the_exported_table(tmp_path):
    from remediator.public_eval import catalog
    assert catalog.expected_spark("PATH_NOT_FOUND") == ("source_missing", "as_is")
    assert catalog.expected_spark("UNRESOLVED_COLUMN.WITH_SUGGESTION") == ("non_resource", "no")
    line = catalog.synth_line({"name": "PATH_NOT_FOUND", "template": "Path does not exist: <path>."})
    assert "[PATH_NOT_FOUND]" in line and "<" not in line
    assert catalog.classify_java("CommitFailedException") == "commit_conflict"
    assert catalog.classify_java("ConnectTimeoutException") == "network_transient"
    assert catalog.classify_py("ConnectionResetError") == "connection_lost"
    assert catalog.classify_py("ConnectionRefusedError") == "service_unreachable"
    rows = [{"id": "X", "expected": None, "got": "unknown", "rerun": "depends", "project": "airflow"},
            {"id": "Y", "expected": "heap", "got": "heap", "rerun": "with_change", "project": "airflow"}]
    csv_text = catalog.export_map(rows)
    assert csv_text.splitlines()[0].startswith("project,id,our_type,rerun,provenance")
    assert csv_text.splitlines()[0].endswith("review,evidence_url")
    assert all("agent-judged" in l for l in csv_text.splitlines()[1:])   # no review applied here


def test_corpus_labels_the_cause_not_the_error():
    from remediator.public_eval import corpus
    assert corpus.label("Increase spark.executor.memory to 8g") == ("heap", "with_change")
    assert corpus.label("see https://stackoverflow.com/questions/40337366/x") == (None, "unknown")
    assert corpus.label("it was an OutOfMemoryError in the worker")[0] != "python_mem"
    assert corpus.label("add the jar with --jars") == ("dependency_missing", "no")


def test_corpus_items_are_read_split_by_time_and_scored(tmp_path):
    from remediator.public_eval import corpus
    rows = []
    for i in range(8):
        rows.append({"source": "stackoverflow", "id": f"so-{i}", "url": "u", "license": "CC BY-SA",
                     "created": 1000 + i, "title": "t",
                     "body_html": "<pre><code>java.net.ConnectException: Connection refused</code></pre>",
                     "answer_html": "<p>Add the dependency with --packages</p>"})
    (tmp_path / "so.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    dev = corpus.report(str(tmp_path), "dev")
    final = corpus.report(str(tmp_path), "final")
    assert dev["items_in_split"] == 6 and final["items_in_split"] == 2
    v = dev["sources"]["stackoverflow"]
    assert v["labelled_by_rules"]["k"] == 6 and v["per_type"]["network_transient"]["called"] == 6
    assert v["exact_type"]["k"] == 0                       # the cause says dependency, the error says network
    assert "no human" in v["label_source"]
