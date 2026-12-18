"""A local language model as a judge: the same question as Jev's, answered on this machine.

    POST <url>/api/chat     (Ollama; any server with the same request and response shape)

One yes/no question per eligible candidate, about the same allow-listed state Jev gets
(shadow.build_context), stored like Jev's score (judge 'llm', judge_version = the model
tag). Nothing it returns becomes an action or a value; a slow, failing or malformed
answer is a status, never raised.

Two ways to get the probability, chosen by REMEDIATOR_LLM_SCORE and stored in the prompt
version so that the two are never mixed in one rate:

    logprob     the probability of the first answer token: P(yes) / (P(yes) + P(no)),
                read from the token log-probabilities the server returns. This is the
                model's own distribution, not a number it wrote.
    selfreport  the model is asked for a number between 0 and 1 and writes it, as JSON.
                A small model's self-reported number is a rough label, not a calibrated
                probability; it exists for servers that do not return log-probabilities.

Temperature 0 and a fixed seed, so the same state gives the same answer on the same
model. Only the allow-listed state and the fixed question are sent, to a server the owner
chose (by default one on this machine).
"""
from __future__ import annotations

import dataclasses
import json
import math
import socket
import time
import urllib.error
import urllib.request

from remediator import config, jev

JUDGE = "llm"
LOGPROB, SELFREPORT = "logprob", "selfreport"
_SYSTEM = ("You judge whether a proposed action will fix a failed data job. You are given "
           "a JSON state. Use only the state.")


def prompt_version(mode: str, graph: bool) -> str:
    """The label stored with a score: how it was obtained, and whether graph facts were in."""
    return f"v1-{mode}" + ("-graph" if graph else "")


def _question() -> str:
    crit = "\n".join(f"- {k}: {v}" for k, v in jev.CRITERIA.items())
    return f"{jev.QUESTION}\nCriteria:\n{crit}\n"


def request_body(state: dict, model: str, mode: str, seed: int) -> dict:
    """Build the chat request for one candidate's question."""
    if mode == LOGPROB:
        ask = _question() + "\nAnswer with one word: yes or no."
        extra = {"logprobs": True, "top_logprobs": 10}
        options = {"temperature": 0, "seed": seed, "num_predict": 3}
    else:
        ask = (_question() + "\nAnswer with JSON only: {\"probability\": <number between 0 and "
               "1, the probability that the answer is yes>}.")
        extra = {"format": {"type": "object", "properties": {"probability": {"type": "number"}},
                            "required": ["probability"]}}
        options = {"temperature": 0, "seed": seed, "num_predict": 40}
    return {"model": model, "stream": False, "options": options, **extra,
            "messages": [{"role": "system", "content": _SYSTEM},
                         {"role": "user", "content": f"{ask}\nState:\n"
                                                     f"{json.dumps(state, sort_keys=True)}"}]}


def _probability_from_logprobs(body: dict) -> float | None:
    """P(yes) / (P(yes) + P(no)) over the first token's top alternatives, or None."""
    entries = body.get("logprobs") or (body.get("message") or {}).get("logprobs") or []
    if not entries or not isinstance(entries, list):
        return None
    tops = entries[0].get("top_logprobs") or [entries[0]]
    yes = no = 0.0
    for t in tops:
        word = str(t.get("token", "")).strip().lower()
        lp = t.get("logprob")
        if not isinstance(lp, (int, float)) or isinstance(lp, bool):
            continue
        if word == "yes":
            yes += math.exp(lp)
        elif word == "no":
            no += math.exp(lp)
    if yes + no <= 0:
        return None
    return yes / (yes + no)


def parse(body, mode: str) -> jev.Answer:
    """Read the probability out of a response; anything else is 'malformed'."""
    try:
        if mode == LOGPROB:
            p = _probability_from_logprobs(body)
        else:
            p = json.loads(body["message"]["content"])["probability"]
            if isinstance(p, bool) or not isinstance(p, (int, float)):
                p = None
        if p is None or not 0.0 <= float(p) <= 1.0:        # also false for NaN
            return jev.Answer(jev.MALFORMED)
        toks = [body.get(k) if isinstance(body.get(k), int) else None
                for k in ("prompt_eval_count", "eval_count")]
        return jev.Answer(jev.OK, float(p), None, *toks)
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        return jev.Answer(jev.MALFORMED)


class LlmClient:
    """Calls a local chat server. One request per candidate, no retry."""

    def __init__(self, model: str, url: str = config.LLM_URL, mode: str = config.LLM_SCORE,
                 timeout_s: float = config.LLM_TIMEOUT_S, seed: int = config.LLM_SEED) -> None:
        self.model = model
        self.url = url.rstrip("/")
        self.mode = mode if mode in (LOGPROB, SELFREPORT) else LOGPROB
        self.timeout_s = timeout_s
        self.seed = seed
        self.judge = JUDGE
        self.time_budget_s = 2 * timeout_s

    def prompt_version(self, graph: bool) -> str:
        return prompt_version(self.mode, graph)

    def score(self, state: dict) -> jev.Answer:
        """Ask the question about one state. Never raises."""
        req = urllib.request.Request(
            f"{self.url}/api/chat", method="POST",
            data=json.dumps(request_body(state, self.model, self.mode, self.seed)).encode(),
            headers={"Content-Type": "application/json"})
        start = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                answer = parse(json.loads(resp.read()), self.mode)
        except (socket.timeout, TimeoutError):
            answer = jev.Answer(jev.TIMEOUT)
        except urllib.error.URLError as exc:
            slow = isinstance(exc.reason, (socket.timeout, TimeoutError))
            answer = jev.Answer(jev.TIMEOUT if slow else jev.ERROR)
        except ValueError:                 # not JSON
            answer = jev.Answer(jev.MALFORMED)
        except Exception:                  # noqa: BLE001 - a judge never breaks a judgment
            answer = jev.Answer(jev.ERROR)
        return dataclasses.replace(answer, latency_ms=int((time.perf_counter() - start) * 1000))


def from_env() -> LlmClient | None:
    """Return a client if the llm judge is switched on and a model is named, else None."""
    if "llm" not in config.JUDGES or not config.LLM_MODEL:
        return None
    return LlmClient(config.LLM_MODEL)
