"""Advice for a human: a short cause and next step from a language model, on escalation.

When a failure is escalated, or classified 'unknown', a person has to look at it. If
REMEDIATOR_ADVICE=on, the judge asks a chat model for a short summary of the likely
cause and a next step, stores it with the decision (decision.advice) and adds it to the
reason the scheduler shows. It is a suggestion only: nothing reads it to decide, no
setting is changed because of it, and a failed or slow call changes nothing.

Any OpenAI-compatible chat endpoint works (POST {base}/chat/completions): a local
Ollama (http://localhost:11434/v1), vLLM, or a hosted provider.

    REMEDIATOR_ADVICE            'on' to ask; anything else (default 'off') never asks
    REMEDIATOR_ADVICE_URL        the endpoint's base URL, e.g. http://localhost:11434/v1
    REMEDIATOR_ADVICE_MODEL      the model name the endpoint knows
    REMEDIATOR_ADVICE_API_KEY    sent as a bearer token if set; read from the process
                                 environment only, never from .env
    REMEDIATOR_ADVICE_TIMEOUT_S  how long one call may take (default 10); in the
                                 synchronous mode the failed task waits for it
    REMEDIATOR_ADVICE_MAX_CHARS  the most characters of evidence sent (default 3000)

What is sent (evidence()), and nothing else: the job type, error code and failure mode,
the error class and error text of the exception the job died with, the decision's
reason, and at most LOG_LINES lines of the stored error excerpt. Every value is passed
through redact() first (credentials in URLs, key=value secrets, bearer tokens, JWTs,
cloud access keys, long tokens, e-mail and IP addresses) and cut to size. No job name,
run id, pod name, namespace, configuration or data is sent.
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.request

from remediator import config

_LOG = logging.getLogger(__name__)
LOG_LINES = 6
LINE_CHARS = 240
TEXT_CHARS = 600
ANSWER_CHARS = 800
SYSTEM = ("You help an on-call data engineer with a failed batch job that an automatic "
          "remediator could not fix. From the evidence, state the most likely cause in one "
          "sentence and the next step to check or change in one or two sentences. Be "
          "specific to the evidence; say so if it is not enough. At most 80 words, plain "
          "text, no preamble.")

_REDACTIONS = (
    (re.compile(r"(\b[a-z][\w+.-]*://)[^/\s:@]+:[^/\s@]+@", re.I), r"\1***:***@"),
    (re.compile(r"(?i)\b(bearer|basic)\s+[\w.~+/=-]+"), r"\1 ***"),
    (re.compile(r"(?i)\b([\w.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|"
                r"access[_-]?key|credential|session)[\w.-]*)(\"?\s*[=:]\s*\"?)[^\s\"',;&)]+"),
     r"\1\2***"),
    (re.compile(r"\beyJ[\w-]{5,}\.[\w-]{5,}\.[\w-]*"), "<jwt>"),
    (re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), "<access-key>"),
    (re.compile(r"\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b"), "<email>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<ip>"),
    # a long run of letters and digits with a digit in it: a key, a hash, a session id
    (re.compile(r"\b(?=[A-Za-z_-]*\d)[A-Za-z0-9+_-]{32,}={0,2}"), "<token>"),
)


def enabled() -> bool:
    """True only when REMEDIATOR_ADVICE is exactly 'on' and an endpoint and model are set."""
    return config.ADVICE == "on" and bool(config.ADVICE_URL and config.ADVICE_MODEL)


def redact(text: str | None, limit: int = TEXT_CHARS) -> str:
    """Return the text with anything that looks like a secret or an address masked, cut
    to `limit` characters."""
    text = (text or "")
    for pattern, repl in _REDACTIONS:
        text = pattern.sub(repl, text)
    return text[:limit]


def evidence(job_type: str, ev: dict, cls: dict, reason: str) -> dict:
    """Return what is sent about one failure; see the module docstring."""
    log = ev.get("log") or {}
    lines = [redact(line.strip(), LINE_CHARS)
             for line in (log.get("excerpt") or "").splitlines() if line.strip()]
    out = {
        "job_type": job_type,
        "error_code": cls.get("error_code"),
        "failure_mode": cls.get("failure_mode"),
        "error_class": redact(cls.get("error_class") or log.get("error_class"), 200),
        "error_text": redact(cls.get("error_text") or log.get("error_text")),
        "decision": redact(reason, 300),
        "log_lines": lines[-LOG_LINES:],
    }
    # Cut the log lines first, then the error text, until it fits
    while len(json.dumps(out)) > config.ADVICE_MAX_CHARS and out["log_lines"]:
        out["log_lines"].pop(0)
    if len(json.dumps(out)) > config.ADVICE_MAX_CHARS:
        out["error_text"] = out["error_text"][:max(0, config.ADVICE_MAX_CHARS // 4)]
    return out


def ask(sent: dict) -> str | None:
    """Ask the configured endpoint for advice on `sent` (evidence()); return its answer,
    or None when it could not be had. Never raises."""
    body = {"model": config.ADVICE_MODEL, "temperature": 0, "max_tokens": 200,
            "messages": [{"role": "system", "content": SYSTEM},
                         {"role": "user", "content": json.dumps(sent, ensure_ascii=False)}]}
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    key = os.environ.get("REMEDIATOR_ADVICE_API_KEY")
    if key:
        headers["Authorization"] = f"Bearer {key}"
    req = urllib.request.Request(f"{config.ADVICE_URL.rstrip('/')}/chat/completions",
                                 data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=config.ADVICE_TIMEOUT_S) as r:
            data = json.load(r)
        text = data["choices"][0]["message"]["content"]
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError, IndexError,
            TypeError) as exc:
        _LOG.warning("no advice: %s", getattr(exc, "reason", None) or type(exc).__name__)
        return None
    text = " ".join(str(text).split())
    return text[:ANSWER_CHARS] or None


def advise(job_type: str, ev: dict, cls: dict, reason: str, log=print) -> dict | None:
    """Return {model, text, sent} for an escalated or unknown failure, or None when
    advice is off or the endpoint gave none."""
    if not enabled():
        return None
    sent = evidence(job_type, ev, cls, reason)
    text = ask(sent)
    if not text:
        log("advice: none (the endpoint did not answer)")
        return None
    log(f"advice (a suggestion, not acted on): {text}")
    return {"model": config.ADVICE_MODEL, "text": text, "sent": sent}
