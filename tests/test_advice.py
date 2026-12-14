"""Advice on escalation (advice.py), against a fake OpenAI-compatible endpoint served
from this process. No test reaches any other address."""
import http.server
import json
import threading
import urllib.parse
import urllib.request

import pytest

from remediator import advice, config, core
from tests.test_flow_db import db  # noqa: F401 - the migrated schema fixture

_URLOPEN = urllib.request.urlopen      # the real one; conftest blocks it in every test
ANSWER = "The driver could not load a class its job needs. Add the jar to the image."


@pytest.fixture
def endpoint(monkeypatch):
    """A chat endpoint on 127.0.0.1 that records each request and answers `reply`."""
    seen = {"requests": [], "reply": {"choices": [{"message": {"content": ANSWER}}]},
            "status": 200}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen["requests"].append((self.path, dict(self.headers), body))
            data = json.dumps(seen["reply"]).encode()
            self.send_response(seen["status"])
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def loopback_only(req, *args, **kw):
        host = urllib.parse.urlsplit(req.full_url).hostname
        assert host == "127.0.0.1", f"a test tried to reach {host}"
        return _URLOPEN(req, *args, **kw)
    monkeypatch.setattr(urllib.request, "urlopen", loopback_only)
    monkeypatch.setattr(config, "ADVICE", "on")
    monkeypatch.setattr(config, "ADVICE_URL", f"http://127.0.0.1:{server.server_port}/v1/")
    monkeypatch.setattr(config, "ADVICE_MODEL", "llama3.2")
    monkeypatch.setattr(config, "ADVICE_TIMEOUT_S", 2.0)
    yield seen
    server.shutdown()


def test_secrets_and_addresses_are_masked():
    text = ("s3a://AKIAABCDEFGHIJKLMNOP:wJalrXUtnFEMI@bucket/x password=hunter2 "
            "Authorization: Bearer abc.def-ghi api_key: \"k-123\" "
            "token eyJhbGciOiJI.eyJzdWIiOiIx.sig ASIAABCDEFGHIJKLMNOP me@corp.example "
            "10.42.0.17:7077 " + "a1" * 24 + " org/apache/hadoop/fs/s3a/S3AFileSystemWithALongName" +
            " org.apache.iceberg.exceptions.CommitFailedException: Cannot commit repro.orders")
    out = advice.redact(text, 2000)
    for secret in ("wJalrXUtnFEMI", "hunter2", "abc.def-ghi", "k-123", "eyJhbGciOiJI",
                   "ASIAABCDEFGHIJKLMNOP", "me@corp.example", "10.42.0.17", "a1" * 24):
        assert secret not in out
    assert "org.apache.iceberg.exceptions.CommitFailedException: Cannot commit repro.orders" in out
    assert "org/apache/hadoop/fs/s3a/S3AFileSystemWithALongName" in out
    assert len(advice.redact("x y " * 2000)) == advice.TEXT_CHARS


def test_only_the_listed_evidence_is_sent_and_it_is_size_limited(evidence, monkeypatch):
    ev = evidence("class_not_found")
    ev["log"]["excerpt"] = "\n".join(f"line {i} password=p{i}" for i in range(50))
    cls = {"error_code": "dependency_missing", "failure_mode": "class_not_found",
           "error_class": "java.lang.ClassNotFoundException", "error_text": "a.B"}
    sent = advice.evidence("spark", ev, cls, "no rule re-runs a missing class")
    assert set(sent) == {"job_type", "error_code", "failure_mode", "error_class",
                         "error_text", "decision", "log_lines"}
    assert sent["log_lines"] == [f"line {i} password=***" for i in range(44, 50)]
    dumped = json.dumps(sent)
    for private in (ev["app_name"], ev["run_id"], str(ev["config"].get("executor_memory"))):
        assert private not in dumped
    monkeypatch.setattr(config, "ADVICE_MAX_CHARS", 400)
    assert len(json.dumps(advice.evidence("spark", ev, cls, "x"))) <= 400


def test_off_by_default_nothing_is_asked(world):
    assert not advice.enabled()
    _, _, d = world["play"]("class_not_found", "r1", {1: "class_not_found"})
    assert not d.retry and d.advice is None and "Advice" not in d.reason
    assert world["ledger"].decisions[0]["advice"] is None


def test_an_escalation_is_given_advice_stored_with_its_decision(world, endpoint, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_ADVICE_API_KEY", "sk-test")
    _, _, d = world["play"]("class_not_found", "r1", {1: "class_not_found"})
    assert not d.retry and d.advice == ANSWER
    assert d.reason.endswith(f"Advice (a suggestion, not acted on): {ANSWER}")
    stored = world["ledger"].decisions[0]
    assert stored["action"] == "escalate" and stored["advice"]["text"] == ANSWER
    assert "Advice" not in stored["reason"]                  # the rule's reason stays its own
    (path, headers, body), = endpoint["requests"]
    assert path == "/v1/chat/completions" and headers["Authorization"] == "Bearer sk-test"
    assert body["model"] == "llama3.2"
    sent = json.loads(body["messages"][1]["content"])
    assert sent == stored["advice"]["sent"] and sent["error_code"] == "dependency_missing"
    # asked once: judging the same failure again returns the stored decision with it
    run = core.RunIdentity("class_not_found", "r1", 1, scheduler="test")
    again = core.judge(run, log=lambda m: None, jev_client=None)
    assert again.advice == ANSWER and len(endpoint["requests"]) == 1


def test_a_re_run_is_not_given_advice(world, endpoint):
    _, _, d = world["play"]("skew_agg", "r1", {1: "skew_agg", 2: None})
    assert d is None and endpoint["requests"] == []


@pytest.mark.parametrize("status,reply", [(500, {"error": "boom"}), (200, {"choices": []}),
                                          (200, ["not", "an", "object"])])
def test_an_endpoint_that_fails_changes_nothing(world, endpoint, status, reply):
    endpoint.update(status=status, reply=reply)
    _, _, d = world["play"]("class_not_found", "r1", {1: "class_not_found"})
    assert not d.retry and d.advice is None and "Advice" not in d.reason
    assert world["ledger"].decisions[0]["action"] == "escalate"


def test_an_endpoint_that_is_not_there_changes_nothing(world, monkeypatch):
    monkeypatch.setattr(config, "ADVICE", "on")
    monkeypatch.setattr(config, "ADVICE_URL", "http://127.0.0.1:9/v1")
    monkeypatch.setattr(config, "ADVICE_MODEL", "m")
    monkeypatch.setattr(urllib.request, "urlopen", _URLOPEN)
    monkeypatch.setattr(config, "ADVICE_TIMEOUT_S", 1.0)
    _, _, d = world["play"]("class_not_found", "r1", {1: "class_not_found"})
    assert not d.retry and d.advice is None


@pytest.mark.skipif(not __import__("os").environ.get("REMEDIATOR_TEST_DSN"),
                    reason="REMEDIATOR_TEST_DSN is not set")
def test_the_advice_is_stored_in_the_ledger(db, endpoint):
    _, d = db["play"]("class_not_found", "r1", {1: "class_not_found"})
    assert d.advice == ANSWER
    [(reason, stored)] = db["q"]("SELECT reason, advice FROM decision")
    assert stored["text"] == ANSWER and stored["model"] == "llama3.2"
    assert stored["sent"]["error_code"] == "dependency_missing" and "Advice" not in reason
