"""Jev (typesafe.ai System One): one probability for one yes/no question.

    POST <endpoint>
    request   {state, model, questions: {<name>: {type: "noul", instructions, criteria}}}
    response  {answers: {<name>: {type: "noul", noul: 0..1}}, usage: {input_tokens, output_tokens}}

(The format is the one the owner's jev-rag-cost-benchmark client uses.)

Here Jev only scores: it answers "will the next attempt of this run complete if this
action is taken?" for a candidate that code produced. Nothing it returns becomes an
action or a value. A slow, failing or malformed answer is reported as a status, never
raised: the rule's answer stands without it.

The API key comes from the process environment only (JEV_API_KEY).
"""
from __future__ import annotations

import dataclasses
import json
import re
import socket
import time
import urllib.error
import urllib.request

from remediator import config

# v1 sent raw counters and many 'unknown's and got scores within 0.1 of each other. v2
# keeps the question and changes the state (shadow.build_context); it was chosen on the
# dev half of the evaluation set (jev_eval.py; the set itself is kept privately).
PROMPT_VERSION = "v2"
# v2 plus a `graph` part in the state (graph/context.facts): what the failure's neighbours
# in the knowledge graph say. Not tuned on the evaluation set (its pairs predate the
# graph); stored apart so that it can be compared with v2 on the same failures.
GRAPH_PROMPT_VERSION = "v2-graph"
QUESTION_NAME = "run_success"
QUESTION = ("Given the failure described in the state, will the next attempt of this run "
            "complete successfully if the action in `candidate` is taken?")
CRITERIA = {
    "true": "The next attempt of the same run reaches COMPLETED inside the observation window.",
    "false": "The next attempt fails again, or does not complete inside the observation window.",
}
OK, TIMEOUT, MALFORMED, ERROR = "ok", "timeout", "malformed", "error"

# What a string in the state may look like: a category, a signal key, a knob name or a
# knob value. No '/', so no path and no URL; no quotes or brackets, so no message text.
_SAFE = re.compile(r"^[A-Za-z0-9_.=:+\- ]{0,120}$")


@dataclasses.dataclass(frozen=True)
class Answer:
    """What one call returned. `score` is set only when status is 'ok'."""

    status: str
    score: float | None = None
    latency_ms: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None


def unsafe_strings(state, path: str = "state") -> list[str]:
    """Return where a state holds a string that does not look like a category or a number.

    The state is built from an allow-list (shadow.build_context); this is the second
    check, on the finished payload, so that a mistake there cannot send free text.
    """
    if isinstance(state, dict):
        bad = [f"{path}.{k}" for k in state if not (isinstance(k, str) and _SAFE.match(k))]
        return bad + [b for k, v in state.items() for b in unsafe_strings(v, f"{path}.{k}")]
    if isinstance(state, (list, tuple)):
        return [b for i, v in enumerate(state) for b in unsafe_strings(v, f"{path}[{i}]")]
    if isinstance(state, str):
        return [] if _SAFE.match(state) else [path]
    if state is None or isinstance(state, (bool, int, float)):
        return []
    return [path]


def request_body(state: dict, model: str) -> dict:
    """Build the request for one candidate's question."""
    return {"state": state, "model": model,
            "questions": {QUESTION_NAME: {"type": "noul", "instructions": QUESTION,
                                          "criteria": CRITERIA}}}


def parse(body) -> Answer:
    """Read the probability out of a response body; anything else is 'malformed'."""
    try:
        answer = body["answers"][QUESTION_NAME]
        score = answer["noul"]
        if answer.get("type") != "noul" or isinstance(score, bool):
            return Answer(MALFORMED)
        score = float(score)
        if not 0.0 <= score <= 1.0:        # also false for NaN
            return Answer(MALFORMED)
        usage = body.get("usage") or {}
        tokens = [usage.get(k) if isinstance(usage.get(k), int) else None
                  for k in ("input_tokens", "output_tokens")]
        return Answer(OK, score, None, *tokens)
    except (KeyError, TypeError, ValueError, AttributeError):
        return Answer(MALFORMED)


class JevClient:
    """Calls Jev over HTTPS. One request per candidate, no retry: a judgment must not
    hold up a failing job, and a missing score changes nothing."""

    def __init__(self, api_key: str, model: str = config.JEV_MODEL,
                 endpoint: str = config.JEV_ENDPOINT,
                 timeout_s: float = config.JEV_TIMEOUT_S) -> None:
        self._api_key = api_key
        self.model = model
        self.endpoint = endpoint
        self.timeout_s = timeout_s

    def score(self, state: dict) -> Answer:
        """Ask the question about one state. Never raises."""
        req = urllib.request.Request(
            self.endpoint, data=json.dumps(request_body(state, self.model)).encode(),
            headers={"Authorization": f"Bearer {self._api_key}",
                     "Content-Type": "application/json"}, method="POST")
        start = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                raw = resp.read()
            answer = parse(json.loads(raw))
        except (socket.timeout, TimeoutError):
            answer = Answer(TIMEOUT)
        except urllib.error.HTTPError:
            answer = Answer(ERROR)
        except urllib.error.URLError as exc:
            slow = isinstance(exc.reason, (socket.timeout, TimeoutError))
            answer = Answer(TIMEOUT if slow else ERROR)
        except ValueError:                 # not JSON
            answer = Answer(MALFORMED)
        except Exception:                  # noqa: BLE001 - a judge never breaks a judgment
            answer = Answer(ERROR)
        return dataclasses.replace(answer, latency_ms=int((time.perf_counter() - start) * 1000))


def from_env() -> JevClient | None:
    """Return a client if JEV_API_KEY is set in the environment, else None."""
    key = config.jev_api_key()
    return JevClient(key) if key else None
