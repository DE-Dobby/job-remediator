"""SparkApplications on the cluster: the labels an attempt is submitted with and found
by, jobs in several namespaces, and the cleanup of what judged attempts leave behind.

The cluster is tests/kubefake.py. The same was run on k3d (docs/kubernetes.md).
"""
import datetime
import logging

import pytest
import yaml

from remediator import cli, config, core, jobtypes, kube, ledger
from remediator.core import RunIdentity
from remediator.errors import JobNotFound, SourceUnavailable
from remediator.jobtypes.spark import JOB_TYPE, collector
from tests.kubefake import FakeKube

RUN = RunIdentity("orders_daily", "scheduled__2026-11-20T03:00:00+00:00", 2,
                  scheduler="airflow:prod", workflow_id="spark_orders_daily", task_id="run")
NOW = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)
DAY = 86400


@pytest.fixture
def cluster(monkeypatch):
    fake = FakeKube()
    monkeypatch.setattr(kube, "client", lambda: fake)
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    monkeypatch.setattr(config, "NAMESPACES", ("spark",))
    monkeypatch.setattr(config, "KUBE_NAME_FALLBACK", "on")
    monkeypatch.setattr(config, "KUBE_CLUSTER", "test")
    monkeypatch.setattr(collector, "history", lambda path: None)
    return fake


# ---------------------------------------------------------------- labels

def test_an_attempts_labels_are_valid_and_tell_runs_and_attempts_apart():
    labels = JOB_TYPE.labels(RUN)
    assert labels == {"remediator/job": "orders_daily", "remediator/run": labels["remediator/run"],
                      "remediator/attempt": "2"}
    assert len(labels["remediator/run"]) == 16
    # the name prefix starts with the same token, so both name one run
    assert JOB_TYPE.unit_name(RUN) == f"orders-daily-{labels['remediator/run'][:8]}-t2"
    other = [RunIdentity("orders_daily", RUN.run_key, 2, scheduler="airflow:prod",
                         workflow_id="another_dag", task_id="run"),
             RunIdentity("orders_daily", "manual__1", 2, scheduler="airflow:prod",
                         workflow_id="spark_orders_daily", task_id="run"),
             RunIdentity("orders_daily", RUN.run_key, 2, scheduler="airflow:prod",
                         workflow_id="spark_orders_daily", task_id="run", map_index=3)]
    assert len({JOB_TYPE.labels(r)["remediator/run"] for r in [RUN, *other]}) == 4
    assert collector.label_value("-a job: with/odd chars" + "x" * 80 + ".") == (
        "a-job--with-odd-chars" + "x" * 41)


def test_the_labels_go_on_the_object_and_on_both_kinds_of_pod():
    manifest = yaml.safe_dump({
        "apiVersion": "sparkoperator.k8s.io/v1beta2", "kind": "SparkApplication",
        "metadata": {"name": "x", "labels": {"job-name": "orders_daily", "remediator/job": "mine"}},
        "spec": {"driver": {"cores": 1, "labels": {"team": "data"}}, "executor": {"instances": 2}}})
    out = yaml.safe_load(JOB_TYPE.label_manifest(manifest, RUN))
    labels = JOB_TYPE.labels(RUN)
    # what the manifest sets itself is kept
    assert out["metadata"]["labels"] == {**labels, "job-name": "orders_daily",
                                         "remediator/job": "mine"}
    assert out["spec"]["driver"] == {"cores": 1, "labels": {**labels, "team": "data"}}
    assert out["spec"]["executor"] == {"instances": 2, "labels": labels}
    for text in ("kind: ConfigMap\n", "- a\n- b\n", "{not yaml", "/path/to/app.yaml"):
        assert JOB_TYPE.label_manifest(text, RUN) == text


# ---------------------------------------------------------------- finding an attempt

def test_an_attempt_is_found_by_its_labels_without_listing_the_namespace(cluster):
    labels = JOB_TYPE.labels(RUN)
    cluster.app("spark", "renamed-by-someone-abc", labels=labels, created="2026-11-20T03:00:05Z")
    cluster.app("spark", "renamed-by-someone-new", labels=labels, created="2026-11-20T03:09:00Z")
    cluster.app("spark", JOB_TYPE.unit_name(RUN) + "-zzzzzzzz",       # same prefix, another attempt
                labels={**labels, "remediator/attempt": "1"}, created="2026-11-20T03:30:00Z")
    assert JOB_TYPE.find(RUN) == "renamed-by-someone-new"              # the most recent
    assert cluster.calls == [("list_apps", "spark",
                              f"remediator/run={labels['remediator/run']},remediator/attempt=2")]


def test_an_object_without_labels_is_found_by_its_name_prefix(cluster, monkeypatch):
    """Submitted before the labels existed, or by a submitter that does not set them."""
    name = JOB_TYPE.unit_name(RUN) + "-6eddf807"
    cluster.app("spark", name, labels={"job-name": "orders_daily"})
    cluster.app("spark", JOB_TYPE.unit_name(RUN) + "-labelled",
                labels={**JOB_TYPE.labels(RUN), "remediator/attempt": "7"})
    assert JOB_TYPE.find(RUN) == name
    assert cluster.calls[-1] == ("list_apps", "spark", "!remediator/run")   # only unlabelled ones
    monkeypatch.setattr(config, "KUBE_NAME_FALLBACK", "off")
    assert JOB_TYPE.find(RUN) is None
    assert JOB_TYPE.find(RunIdentity("orders_daily", "another", 2)) is None


def test_a_cluster_that_does_not_answer_is_logged_and_read_as_nothing_there(cluster, caplog):
    cluster.app("spark", "a", labels=JOB_TYPE.labels(RUN))
    cluster.fail["list_apps"] = kube.KubeError("GET ...: no answer ReadTimeoutError")
    cluster.fail["get_app"] = cluster.fail["list_nodes"] = cluster.fail["list_apps"]
    with caplog.at_level(logging.WARNING):
        assert JOB_TYPE.find(RUN) is None and JOB_TYPE.failed_units() == []
        assert collector.nodes() == []
        with pytest.raises(JobNotFound):
            JOB_TYPE.collect("a")
    assert "SparkApplications in spark: GET ...: no answer" in caplog.text


def test_a_judgment_does_not_take_a_cluster_that_did_not_answer_for_no_job(cluster, monkeypatch):
    """Asked strictly, as judge() asks: no answer is an error, not "nothing there", and
    nothing reaches the ledger."""
    cluster.app("spark", "a", labels=JOB_TYPE.labels(RUN))
    monkeypatch.setattr(core.ledger, "connect", lambda: pytest.fail("the ledger was opened"))
    down = kube.KubeError("GET ...: no answer ReadTimeoutError")
    cluster.fail["list_apps"] = down
    with pytest.raises(SourceUnavailable, match="SparkApplications in spark: GET .* no answer"):
        JOB_TYPE.find(RUN, strict=True)
    with pytest.raises(SourceUnavailable):
        core.judge(RUN, log=lambda m: None)
    with pytest.raises(SourceUnavailable):                # whether it still runs is not known
        core.stop_unit(RUN, log=lambda m: None)
    # found, but its record, its pods or its log cannot be read: not judged either
    for verb in ("get_app", "list_pods", "pod_log"):
        cluster.fail = {verb: kube.KubeError("GET ...: 403 Forbidden", 403)}
        with pytest.raises(SourceUnavailable):
            core.judge(RUN, log=lambda m: None)
    # a driver pod that is not there has no log; that is an answer
    cluster.fail = {"pod_log": kube.KubeError("GET ...: 404 Not Found", 404)}
    assert JOB_TYPE.collect("a", strict=True)["state"] == "FAILED"
    cluster.fail = {"list_apps": kube.KubeSetupError("no Kubernetes configuration")}
    with pytest.raises(SourceUnavailable, match="no Kubernetes configuration"):
        JOB_TYPE.find(RUN, strict=True)


# ---------------------------------------------------------------- several namespaces

def test_jobs_in_several_namespaces_are_found_and_named_by_where_they_are(cluster, monkeypatch):
    monkeypatch.setattr(config, "NAMESPACES", ("spark", "etl"))
    labels = JOB_TYPE.labels(RUN)
    cr = cluster.app("etl", "orders-1", labels=labels)
    cluster.pod("etl", "orders-1-driver", app="orders-1")
    cluster.pod("spark", "orders-1-driver", app="orders-1")          # another job's, same name
    cluster.logs[("etl", "orders-1-driver")] = "java.lang.OutOfMemoryError: Java heap space"
    cluster.app("spark", "local-1")
    assert JOB_TYPE.find(RUN) == "etl/orders-1"
    assert sorted(JOB_TYPE.failed_units()) == ["etl/orders-1", "local-1"]
    for name in ("etl/orders-1", "orders-1"):                        # a bare name is searched for
        ev = JOB_TYPE.collect(name)
        assert ev["app_name"] == "orders-1"
        assert ev["unit"] == {"cluster": "test", "namespace": "etl", "uid": cr["metadata"]["uid"]}
        assert ev["driver"]["pod_name"] == "orders-1-driver" and ev["log"]["jvm_oom"]
    assert ("pod_log", "etl", "orders-1-driver", collector.LOG_TAIL) in cluster.calls
    assert ("list_pods", "spark", "sparkoperator.k8s.io/app-name=orders-1") not in cluster.calls
    with pytest.raises(JobNotFound):
        JOB_TYPE.collect("spark/orders-1")
    assert collector.unit_name("spark", "a") == "a" and collector.split_name("a") == (None, "a")


def test_stop_deletes_in_the_units_own_namespace(cluster, monkeypatch):
    monkeypatch.setattr(config, "NAMESPACES", ("spark", "etl"))
    cluster.app("etl", "orders-1", state="RUNNING")
    cluster.pod("etl", "orders-1-driver", app="orders-1", phase="Running")
    assert JOB_TYPE.stop("etl/orders-1") is True
    assert not cluster.apps and not cluster.pods


# ---------------------------------------------------------------- cleanup: what may go

def _unit(state="FAILED", ended_at="2026-11-20T03:00:00Z", **more):
    return {"name": "a", "cluster": "test", "namespace": "spark", "uid": "u", "state": state,
            "ended": state in collector.FINAL_STATES, "ended_at": ended_at, **more}


JUDGED = {"failure_id": 1, "decision_id": 1, "attempt_state": "FAILED"}


@pytest.mark.parametrize("unit, record, kept_because", [
    (_unit(), JUDGED, None),
    (_unit("SUBMISSION_FAILED"), JUDGED, None),
    (_unit("COMPLETED"), {"attempt_state": "COMPLETED"}, None),
    (_unit("RUNNING"), JUDGED, "it has not ended (state 'RUNNING')"),
    (_unit("FAILING"), JUDGED, "it has not ended (state 'FAILING')"),
    (_unit(""), JUDGED, "it has not ended (state 'none')"),
    (_unit(), None, "its failure is not in the ledger: not judged yet"),
    (_unit(), {"attempt_state": "FAILED"}, "its failure is not in the ledger: not judged yet"),
    (_unit(), {"failure_id": 1}, "its failure is stored but no decision was made on it"),
    (_unit("COMPLETED"), None, "no attempt in the ledger recorded it as completed"),
    (_unit("COMPLETED"), {"attempt_state": "FAILED"},
     "no attempt in the ledger recorded it as completed"),
    (_unit(ended_at="2026-11-27T00:00:00Z"), JUDGED, "it ended 4.0 day(s) ago; kept for 7"),
    (_unit(ended_at=None), JUDGED, "when it ended is not known"),
])
def test_what_may_be_deleted(unit, record, kept_because):
    assert core.cleanup_verdict(unit, record, NOW, 7 * DAY) == kept_because


def test_a_failure_nobody_decided_on_goes_only_when_asked():
    stored = {"failure_id": 1}
    assert core.cleanup_verdict(_unit(), stored, NOW, 7 * DAY, classified=True) is None
    assert core.cleanup_verdict(_unit("RUNNING"), stored, NOW, 0, classified=True)
    assert core.cleanup_verdict(_unit(), None, NOW, 0, classified=True)


# ---------------------------------------------------------------- cleanup: on the cluster

@pytest.fixture
def leftovers(cluster, monkeypatch):
    """Five SparkApplications with their pods, and a ledger that knows four of them."""
    old, new = "2026-11-20T03:00:00Z", "2026-11-29T03:00:00Z"
    records = {}
    for name, state, ended, record in (
            ("judged-old", "FAILED", old, JUDGED),
            ("done-old", "COMPLETED", old, {"attempt_state": "COMPLETED"}),
            ("judged-new", "FAILED", new, JUDGED),
            ("unjudged-old", "FAILED", old, None),
            ("running", "RUNNING", None, JUDGED)):
        cr = cluster.app("spark", name, state=state, ended_at=ended, created=old)
        phase = "Running" if state == "RUNNING" else "Failed"
        cluster.pod("spark", f"{name}-driver", app=name, phase=phase)
        cluster.pod("spark", f"{name}-exec-1", app=name, phase=phase, role="executor")
        if record:
            records[("spark", cr["metadata"]["uid"])] = {
                "failure_id": None, "decision_id": None, "attempt_state": None, **record}
    asked = []
    monkeypatch.setattr(ledger, "connect", lambda: type("Conn", (), {"close": lambda s: None})())
    monkeypatch.setattr(ledger, "unit_records", lambda conn, cluster_name, uids:
                        asked.append((cluster_name, sorted(uids))) or records)
    monkeypatch.setattr(core, "_now", lambda: NOW)
    monkeypatch.setattr(jobtypes, "get", lambda name: JOB_TYPE)
    cluster.asked = asked
    cluster.calls.clear()
    return cluster


def test_a_dry_run_says_what_would_go_and_changes_nothing(leftovers):
    log = []
    done = core.cleanup(retention_s=7 * DAY, dry_run=True, log=log.append)
    assert [d["name"] for d in done["deleted"]] == ["done-old", "judged-old"]
    assert done["deleted"][1]["pods"] == ["judged-old-driver", "judged-old-exec-1"]
    assert leftovers.changes() == [] and len(leftovers.apps) == 5 and len(leftovers.pods) == 10
    assert log[1] == ("would delete judged-old (FAILED, ended 2026-11-20T03:00:00Z) "
                      "and 2 pod(s)")
    assert leftovers.asked == [("test", sorted(a["metadata"]["uid"]
                                               for a in leftovers.apps.values()))]


def test_only_judged_units_past_the_retention_are_deleted_with_their_pods(leftovers):
    leftovers.keep_pods = True                 # as if garbage collection did not reach them
    done = core.cleanup(retention_s=7 * DAY, log=lambda m: None)
    assert sorted(n for _, n in leftovers.apps) == ["judged-new", "running", "unjudged-old"]
    assert sorted(n for _, n in leftovers.pods) == [
        f"{a}-{p}" for a in ("judged-new", "running", "unjudged-old") for p in ("driver", "exec-1")]
    assert {k["name"]: k["why"] for k in done["kept"]} == {
        "judged-new": "it ended 1.9 day(s) ago; kept for 7",
        "unjudged-old": "its failure is not in the ledger: not judged yet",
        "running": "it has not ended (state 'RUNNING')"}
    assert not done["failed"]
    # each delete names the uid that was looked at
    uids = {c[3] for c in leftovers.changes()}
    assert None not in uids and len(uids) == 6


def test_a_unit_is_looked_at_again_before_it_is_deleted(leftovers):
    """Between the list and the delete: resubmitted under the same name, restarted by
    the operator, or a pod of it still running."""
    units = {u["name"]: u for u in collector.units()}
    leftovers.app("spark", "done-old", state="COMPLETED")            # a new object, new uid
    assert collector.delete_unit(units["done-old"])["why"] == "another object has its name now"
    leftovers.apps[("spark", "judged-old")]["status"]["applicationState"]["state"] = "RUNNING"
    assert collector.delete_unit(units["judged-old"])["why"] == "its state is now 'RUNNING'"
    leftovers.pods[("spark", "judged-new-exec-1")]["status"]["phase"] = "Running"
    assert collector.delete_unit(units["judged-new"])["why"] == (
        "pod judged-new-exec-1 is still running or waiting")
    del leftovers.apps[("spark", "unjudged-old")]
    assert collector.delete_unit(units["unjudged-old"])["why"] == "it is gone already"
    assert leftovers.changes() == []


def test_one_refused_delete_does_not_stop_the_others(leftovers):
    refused = kube.KubeError("DELETE ...: 403 Forbidden", 403)
    real = leftovers.delete_app

    def delete_app(namespace, name, uid=None):
        if name == "done-old":
            raise refused
        return real(namespace, name, uid)
    leftovers.delete_app = delete_app
    done = core.cleanup(retention_s=7 * DAY, log=lambda m: None)
    assert [f["name"] for f in done["failed"]] == ["done-old"]
    assert [d["name"] for d in done["deleted"]] == ["judged-old"]


def test_nothing_is_deleted_when_the_cluster_or_the_ledger_cannot_be_read(leftovers, monkeypatch):
    leftovers.fail["list_apps"] = kube.KubeError("GET ...: no answer")
    with pytest.raises(kube.KubeError):
        core.cleanup(retention_s=0)
    del leftovers.fail["list_apps"]

    def down(*a):
        raise RuntimeError("ledger down")
    monkeypatch.setattr(ledger, "unit_records", down)
    with pytest.raises(RuntimeError):
        core.cleanup(retention_s=0)
    assert leftovers.changes() == []


def test_a_task_log_collector_leaves_nothing_to_clean(leftovers, monkeypatch):
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    assert core.cleanup(retention_s=0) == {"deleted": [], "kept": [], "failed": []}
    assert leftovers.calls == []


def test_the_command(leftovers, capsys, monkeypatch):
    monkeypatch.setattr(config, "UNIT_RETENTION_DAYS", 7.0)
    assert cli.main(["cleanup", "--dry-run", "-v"]) == 0
    out = capsys.readouterr().out
    assert "would delete done-old (COMPLETED" in out
    assert "kept running: it has not ended (state 'RUNNING')" in out
    assert out.splitlines()[-1] == ("2 unit(s) and 4 pod(s) would be deleted, 3 kept, "
                                    "0 could not be deleted")
    assert len(leftovers.apps) == 5
    assert cli.main(["cleanup", "--retention-days", "1"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        "3 unit(s) and 6 pod(s) deleted, 2 kept, 0 could not be deleted")
    assert sorted(n for _, n in leftovers.apps) == ["running", "unjudged-old"]
    leftovers.app("spark", "judged-other", ended_at="2026-11-20T03:00:00Z")
    assert cli.main(["cleanup", "--only", "running*", "--retention-days", "0", "-v"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "kept running: it has not ended (state 'RUNNING')",
        "0 unit(s) and 0 pod(s) deleted, 1 kept, 0 could not be deleted"]
    leftovers.fail["list_apps"] = kube.KubeError("GET ...: 403 Forbidden", 403)
    with pytest.raises(SystemExit, match="cleanup: GET ...: 403 Forbidden"):
        cli.main(["cleanup"])
