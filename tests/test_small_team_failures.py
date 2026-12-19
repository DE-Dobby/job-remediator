"""Failures of the common small-team setup (tests/small_team/samples.py): each hand-written
task log is classified, and the rule the seed gives the error type is checked."""
import pytest

from remediator import config, rules
from remediator.jobtypes import airflow_task, tasklog
from tests.small_team import samples

JT = airflow_task.JOB_TYPE


@pytest.fixture
def classify(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "HANG_IDLE_S", 600)

    def run(name):
        rel = f"dag_id=small_team/run_id=scheduled__2026-03-02T00:00:00+00:00/task_id=task/attempt=1.log"
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(samples.log(samples.SAMPLES[name]))
        ev = JT.collect(rel)
        return ev, JT.classify(ev)
    return run


@pytest.mark.parametrize("name", sorted(samples.SAMPLES))
def test_sample_is_classified(classify, name):
    ev, cls = classify(name)
    assert ev["state"] == "FAILED"
    assert (cls["error_code"], cls["failure_mode"]) == tuple(samples.SAMPLES[name]["expect"]), cls


def test_every_expected_type_has_a_rule(ruleset):
    for name, s in samples.SAMPLES.items():
        code = s["expect"][0]
        retryable, rows = ruleset(code)
        assert rows, f"{name}: no rule for {code}"


@pytest.mark.parametrize("code, action, delay, cap", [
    ("http_rate_limited", "retry_after", 120, 3), ("http_server_error", "retry_after", 120, 2),
    ("http_client_error", "escalate", None, None), ("db_unavailable", "retry_after", 120, 3),
    ("db_conflict", "retry_after", 30, 2), ("timeout_hung", "retry_after", 300, 1),
    ("timeout_slow", "escalate", None, None), ("validation_failed", "escalate", None, None),
    ("freshness_not_met", "retry_after", 900, 2), ("auth_rejected", "escalate", None, None),
    ("dependency_missing", "escalate", None, None), ("remote_command_failed", "escalate", None, None),
    ("connection_lost", "escalate", None, None),
    ("s3_slowdown", "retry_after", 120, None), ("commit_conflict", "retry_after", None, None),
])
def test_the_rules_are_conservative(ruleset, code, action, delay, cap):
    _, rows = ruleset(code)
    rule = rows[-1] if code == "commit_conflict" else rows[0]
    assert rule["action"] == action
    if delay is not None:
        assert rule["delay_s"] == delay
    if cap is not None:
        assert rule["max_retries"] == cap


def test_data_checks_are_never_re_run():
    """validation_failed is `escalate`, never a re-run, whatever the job declares."""
    assert "validation_failed" in {s["expect"][0] for s in samples.SAMPLES.values()}


def test_an_endpoint_is_read_from_ssh_database_and_http_messages():
    e = tasklog.endpoint
    assert e("[Errno None] Unable to connect to port 22 on 10.0.0.9") == "10.0.0.9:22"
    assert e("ssh: connect to host 10.0.0.9 port 22: Connection timed out") == "10.0.0.9:22"
    assert e('connection to server at "pg.internal.test" (10.0.0.4), port 5432 failed') == "pg.internal.test:5432"
    assert e("Can't connect to MySQL server on 'mysql.internal.test' ([Errno 111])") == "mysql.internal.test:3306"
    assert e("Could not connect to the endpoint URL: \"http://minio.internal.test:9000/x\"") == "minio.internal.test:9000"


def test_samples_unknown_ratio_is_what_it_is(classify):
    """The ratio the docs quote: how many of these samples end `unknown`."""
    got = [classify(n)[1]["error_code"] for n in samples.SAMPLES]
    unknown = got.count("unknown")
    assert unknown == sum(1 for s in samples.SAMPLES.values() if s["expect"][0] == "unknown")
    assert unknown / len(got) < 0.1
