"""Regression tests for the cross-review of the exception catalog (docs/evaluation.md).

Each of the review's 32 unsafe findings is a name that was read as 'retry' (or as a
setting to move) where the request may already have landed, the same failure would
repeat, or the setting cannot help. They are read now, and the answer is a human's.
"""
import pytest

from remediator import rules
from remediator.jobtypes import airflow_task as JT


def _task(cls, message="failure"):
    return {"task": {"failed": True, "exceptions": [{"class": cls, "message": message}],
                     "exception": cls, "message": message, "error_lines": []}}


def _action(ruleset, code):
    retryable, rows = ruleset(code)
    sug = rules.choose(code, retryable, rows, {}, None, lambda *_: None)
    return sug["action"]


@pytest.mark.parametrize("cls,code", [
    # PyIceberg: a 5xx on a catalog call may be a commit that landed (503 is not turned
    # into CommitStateUnknownException by the client)
    ("pyiceberg.exceptions.ServiceUnavailableError", "commit_state_unknown"),
    ("pyiceberg.exceptions.ServerError", "commit_state_unknown"),
    ("pyiceberg.exceptions.CommitStateUnknownException", "commit_state_unknown"),
    # the bare parent also stands for 422 and for the two above: judged by the concrete class
    ("pyiceberg.exceptions.RESTError", "unknown"),
    # 403 is a permission; 401 may be wrong credentials; only 419 says expired
    ("pyiceberg.exceptions.ForbiddenError", "permission_denied"),
    ("pyiceberg.exceptions.UnauthorizedError", "auth_rejected"),
    ("pyiceberg.exceptions.AuthorizationExpiredError", "auth_expired"),
    # a connection that broke after it was made, or a timeout: the other side may have acted
    ("ConnectionResetError", "connection_lost"),
    ("ConnectionAbortedError", "connection_lost"),
    ("BrokenPipeError", "connection_lost"),
    ("ConnectionError", "connection_lost"),
    ("TimeoutError", "connection_lost"),
])
def test_a_name_that_may_have_reached_the_other_side_is_read_and_escalated(ruleset, cls, code):
    got = JT.classify(_task(cls))["error_code"]
    assert got == code
    if code in ("commit_state_unknown", "permission_denied", "auth_rejected", "connection_lost",
                "unknown"):
        assert _action(ruleset, code) == "escalate"


def test_a_refused_connection_is_still_a_plain_retry_after_a_wait(ruleset):
    """Nothing listened, so nothing was done: this is the one connection error that is safe."""
    got = JT.classify(_task("ConnectionRefusedError", "[Errno 111] Connection refused"))
    assert got["error_code"] == "service_unreachable"
    assert _action(ruleset, "service_unreachable") == "retry_after"


def test_a_throttled_catalog_call_is_refused_before_it_ran_and_waits(ruleset):
    got = JT.classify(_task("pyiceberg.exceptions.TooManyRequestsError"))
    assert got["error_code"] == "catalog_throttled"
    assert _action(ruleset, "catalog_throttled") == "retry_after"


@pytest.mark.parametrize("code", ["source_missing", "connection_lost", "auth_rejected", "node_lost",
                                  "host_unreachable"])
def test_the_seed_escalates_what_the_review_found_unsafe_to_wait_for(ruleset, code):
    """A missing path may be a typo, not a late upstream: the shipped rule is a human's."""
    assert _action(ruleset, code) == "escalate"


def test_an_evicted_pod_waits_before_the_rerun(ruleset):
    assert _action(ruleset, "pod_evicted") == "retry_after"
    assert ruleset("pod_evicted")[1][0]["delay_s"] == 120


@pytest.mark.parametrize("cls,message,code", [
    ("java.net.UnknownHostException", "minio.storage.svc", "host_unreachable"),
    ("java.net.NoRouteToHostException", "No route to host", "host_unreachable"),
    ("java.net.SocketTimeoutException", "Read timed out", "connection_lost"),
])
def test_a_spark_driver_name_the_review_found_unsafe_is_read_and_escalated(ruleset, healthy, cls, message, code):
    from remediator.jobtypes.spark.classifier import classify
    healthy["log"]["exceptions"] = [{"class": cls, "message": message}]
    assert classify(healthy)["error_code"] == code
    assert _action(ruleset, code) == "escalate"


def test_a_lost_node_is_read_and_left_to_a_human(ruleset, healthy):
    from remediator.jobtypes.spark.classifier import classify
    healthy["log"]["node_lost"] = True
    assert classify(healthy)["error_code"] == "node_lost"
    assert _action(ruleset, "node_lost") == "escalate"


def test_the_grouping_window_depends_on_the_kind_of_resource(monkeypatch):
    from remediator import config
    assert config.window_for("node") == 1800
    assert config.window_for("catalog") == 600
    assert config.window_for("something-else") == config.INFRA_WINDOW_S
    monkeypatch.setenv("REMEDIATOR_WINDOW_NODE_S", "60")
    assert config.window_for("node") == 60
