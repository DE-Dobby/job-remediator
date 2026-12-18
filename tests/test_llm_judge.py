"""The local language-model judge, against a fake chat server on localhost."""
import json
import math
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from remediator import config, jev, llm_judge

_REAL_URLOPEN = urllib.request.urlopen      # the suite's guard replaces it per test


@pytest.fixture(autouse=True)
def _localhost_only(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", _REAL_URLOPEN)


STATE = {"failure": {"error_type": "commit_conflict", "attempt": 1}, "candidate": {"kind": "retry"}}


def _serve(reply, delay=0.0):
    seen = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, body))
            if delay:
                threading.Event().wait(delay)
            out = reply(body) if callable(reply) else reply
            raw = json.dumps(out).encode() if not isinstance(out, bytes) else out
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, seen


@pytest.fixture
def serve():
    servers = []

    def make(reply, delay=0.0):
        srv, seen = _serve(reply, delay)
        servers.append(srv)
        return f"http://127.0.0.1:{srv.server_port}", seen
    yield make
    for s in servers:
        s.shutdown()


def _lp(yes, no):
    return {"message": {"content": "Yes"}, "prompt_eval_count": 120, "eval_count": 1,
            "logprobs": [{"token": "Yes", "logprob": math.log(yes), "top_logprobs": [
                {"token": "Yes", "logprob": math.log(yes)}, {"token": "no", "logprob": math.log(no)},
                {"token": "The", "logprob": -9.0}]}]}


def test_logprob_probability_and_request_shape(serve):
    url, seen = serve(_lp(0.6, 0.2))
    a = llm_judge.LlmClient("m", url, llm_judge.LOGPROB, 5, 3).score(STATE)
    assert a.status == jev.OK and a.score == pytest.approx(0.75)
    assert (a.input_tokens, a.output_tokens) == (120, 1) and a.latency_ms is not None
    path, body = seen[0]
    assert path == "/api/chat" and body["options"]["temperature"] == 0
    assert body["options"]["seed"] == 3 and body["logprobs"] is True and body["stream"] is False
    assert json.dumps(STATE, sort_keys=True) in body["messages"][1]["content"]


def test_logprob_without_yes_or_no_is_malformed(serve):
    url, _ = serve({"logprobs": [{"token": "The", "logprob": -0.1, "top_logprobs": []}]})
    assert llm_judge.LlmClient("m", url, llm_judge.LOGPROB, 5, 1).score(STATE).status == jev.MALFORMED


def test_server_without_logprobs_is_malformed_not_guessed(serve):
    url, _ = serve({"message": {"content": "yes"}})
    assert llm_judge.LlmClient("m", url, llm_judge.LOGPROB, 5, 1).score(STATE).status == jev.MALFORMED


def test_selfreport_json_number(serve):
    url, seen = serve({"message": {"content": '{"probability": 0.35}'}, "eval_count": 9})
    a = llm_judge.LlmClient("m", url, llm_judge.SELFREPORT, 5, 1).score(STATE)
    assert a.status == jev.OK and a.score == 0.35 and a.output_tokens == 9
    assert "format" in seen[0][1] and "logprobs" not in seen[0][1]


@pytest.mark.parametrize("content", ['{"probability": 1.4}', '{"probability": "high"}',
                                     '{"probability": true}', "not json", '{"p": 0.5}'])
def test_selfreport_bad_values_are_malformed(serve, content):
    url, _ = serve({"message": {"content": content}})
    assert llm_judge.LlmClient("m", url, llm_judge.SELFREPORT, 5, 1).score(STATE).status == jev.MALFORMED


def test_timeout_and_unreachable_and_garbage(serve):
    url, _ = serve(_lp(0.5, 0.5), delay=1.0)
    assert llm_judge.LlmClient("m", url, llm_judge.LOGPROB, 0.2, 1).score(STATE).status == jev.TIMEOUT
    assert llm_judge.LlmClient("m", "http://127.0.0.1:9", llm_judge.LOGPROB, 1, 1).score(STATE).status == jev.ERROR
    url2, _ = serve(b"<html>")
    assert llm_judge.LlmClient("m", url2, llm_judge.LOGPROB, 5, 1).score(STATE).status == jev.MALFORMED


def test_prompt_version_names_the_method_and_the_graph():
    assert llm_judge.prompt_version("logprob", False) == "v1-logprob"
    assert llm_judge.prompt_version("selfreport", True) == "v1-selfreport-graph"


def test_off_unless_switched_on_and_named(monkeypatch):
    monkeypatch.setattr(config, "JUDGES", ("jev",)); monkeypatch.setattr(config, "LLM_MODEL", "m")
    assert llm_judge.from_env() is None
    monkeypatch.setattr(config, "JUDGES", ("jev", "llm")); monkeypatch.setattr(config, "LLM_MODEL", "")
    assert llm_judge.from_env() is None
    monkeypatch.setattr(config, "LLM_MODEL", "llama3.1:8b")
    assert llm_judge.from_env().model == "llama3.1:8b"
