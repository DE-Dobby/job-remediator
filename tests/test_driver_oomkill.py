"""A driver container the kernel killed (exit 137) is driver memory, not `unknown`.

Seen on the first cluster run (k3d, 2026-12-09) on a deliberately small driver: no
exception in the log, the executors simply stopped, and no branch matched.
"""
import pytest

from remediator import rules
from remediator.jobtypes.spark import JOB_TYPE, capacity, classifier
from remediator.jobtypes.spark.classifier import classify


def _code(ev):
    cls = classify(ev)
    return cls["error_code"], cls["failure_mode"]


def _driver_killed(ev, reason="OOMKilled", **driver):
    """The kernel kills the driver; its executors then just stop (exit 0, or 1)."""
    ev["driver"].update(exit_code=137, reason=reason, **driver)
    for e in ev["executors"]:
        e.update(exit_code=0, reason="Completed")
    ev["oom_killed"], ev["jvm_oom_exit"] = [], []
    return ev


def test_a_driver_container_kill_is_driver_memory_not_unknown(healthy):
    cls = classify(_driver_killed(healthy))
    assert (cls["error_code"], cls["failure_mode"]) == ("driver", "container_sigkill")
    assert cls["evidence"][0].endswith("-driver OOMKilled (exit 137)")
    assert cls["evidence"][1] == "driver memory=1g · memoryOverhead=409m (Spark's default)"
    healthy["driver"]["reason"] = "Error"                      # 137 without the reason
    assert classify(healthy)["failure_mode"] == "container_sigkill"


def test_the_lever_is_the_drivers_overhead(healthy, ruleset):
    ev = _driver_killed(healthy)

    def suggest(cfg):
        return rules.choose("driver", *ruleset("driver"), cfg, "container_sigkill",
                            classifier.current_value, classifier.default_value)
    # Unset: Spark gave this Python driver max(384, 0.4 x 1g) = 409m; the step starts there.
    sug = suggest(ev["config"])
    assert (sug["suggest_path"], sug["suggest_from"], sug["suggest_to"]) == (
        "driver.memoryOverhead", "409m", "640m")
    # A large driver's default is stepped from where it is: never a step down.
    sug = suggest({**ev["config"], "driver_memory": "2g"})
    assert (sug["suggest_from"], sug["suggest_to"]) == ("819m", "1280m")
    # A tiny one goes to the rule's at_least first, as the fixed steps did.
    sug = suggest({**ev["config"], "driver_memory": "512m", "driver_overhead": "256m"})
    assert (sug["suggest_from"], sug["suggest_to"]) == ("256m", "512m")
    # Set by the job, as on the commit-conflict writers.
    sug = suggest({**ev["config"], "driver_memory": "512m", "driver_overhead": "512m"})
    assert (sug["suggest_from"], sug["suggest_to"]) == ("512m", "768m")
    sug = suggest({**ev["config"], "driver_overhead": "16g"})
    assert sug["action"] == "escalate" and "ceiling" in sug["no_suggest_reason"]
    # The other driver modes keep their lever.
    sug = rules.choose("driver", *ruleset("driver"), ev["config"], "broadcast_build",
                       classifier.current_value, classifier.default_value)
    assert (sug["suggest_path"], sug["suggest_to"]) == ("driver.memory", "1536m")


@pytest.mark.parametrize("app_type,memory,conf,overhead", [
    ("Python", "1g", {}, "409m"), ("Scala", "1g", {}, "384m"), ("Scala", "8g", {}, "819m"),
    ("Python", None, {}, "409m"),
    ("Scala", "8g", {"spark.driver.memoryOverheadFactor": "0.25"}, "2048m"),
    ("Python", "512m", {"spark.driver.minMemoryOverhead": "600m"}, "600m"),
])
def test_default_driver_overhead(app_type, memory, conf, overhead):
    cfg = {"app_type": app_type, "driver_memory": memory, "conf": conf}
    assert classifier.default_driver_overhead(cfg) == overhead
    assert JOB_TYPE.default_value("driver.memoryOverhead", cfg) == overhead
    assert JOB_TYPE.default_value("executor.memory", cfg) is None


def test_the_whole_flow_raises_the_overhead_and_reruns(world):
    """Through the core: classified, one override written, the next attempt submitted
    with it; killed again, the next step; then it completes and the value is kept."""
    kill = lambda ev: _driver_killed(ev) if ev["state"] == "FAILED" else None
    _, submitted, d = world["play"]("writer", "r1", {1: "ansi_error", 2: "ansi_error", 3: None},
                                    mutate=kill)
    assert d is None and submitted == [
        {}, {"driver.memoryOverhead": "640m"}, {"driver.memoryOverhead": "1g"}]
    led = world["ledger"]
    assert [(f["error_code"], f["failure_mode"], f["decision"]) for f in led.failures] == [
        ("driver", "container_sigkill", "adjust")] * 2
    assert [led.outcomes[x["decision_id"]] for x in led.decisions] == ["failed_same", "succeeded"]


def test_a_driver_kill_ends_the_job_whatever_else_is_in_the_evidence(healthy):
    ev = _driver_killed(healthy)
    ev["executors"][0].update(exit_code=137, reason="OOMKilled")   # an executor died earlier
    ev["oom_killed"] = [ev["executors"][0]]
    ev["log"].update(jvm_oom=True, broadcast_build=True)
    assert _code(ev) == ("driver", "container_sigkill")
    ev["log"]["python_memory_error"] = True                        # an exception names the cause
    assert _code(ev) == ("python_mem", "rlimit_memoryerror")


def test_an_evicted_driver_is_not_a_memory_setting(healthy):
    ev = _driver_killed(healthy, reason="Error", pod_reason="Evicted",
                        pod_message="The node was low on resource: memory.")
    assert _code(ev) == ("pod_evicted", "driver_evicted")


def test_a_driver_that_merely_failed_is_unchanged(evidence):
    for job in ("ansi_error", "driver_broadcast", "udf_oom_killed"):
        assert evidence(job)["driver"]["exit_code"] == 1
    assert _code(evidence("driver_broadcast")) == ("driver", "broadcast_build")


def test_the_drivers_container_is_checked_against_the_node(evidence, monkeypatch):
    cfg = evidence("driver_broadcast")["config"]               # Python, driver 1g, no overhead
    assert capacity.driver_total_mb(cfg, "driver.memory", "2g") == 2048 + 819
    assert capacity.driver_total_mb(cfg, "driver.memoryOverhead", "768m") == 1024 + 768
    monkeypatch.setattr(capacity, "node_capacity_mb", lambda: 2984)
    assert JOB_TYPE.blocked(cfg, "driver.memory", "2g") is None
    assert JOB_TYPE.blocked({**cfg, "driver_memory": "2g"}, "driver.memoryOverhead", "1g") == (
        "driver.memoryOverhead=1g exceeds the largest node's capacity (2984MiB): "
        "the pod would stay Pending forever")
