"""Masking of secrets in error text, for anything that is stored for learning, exported, or
sent to a model.

The masks are the ones advice.py always had (credentials in URLs, key=value secrets, bearer
and basic tokens, JWTs, cloud access keys, e-mail and IP addresses, long tokens) plus the
ones an error text from a data stack adds: a connection string with a password in it
(`postgresql://u:p@host/db`, `jdbc:...?password=x`, `user=u password=p` DSN pairs), AWS
secret keys next to their name, private-key blocks, `Authorization` headers, a cookie, and
optionally host names. Nothing here can tell a secret from a harmless long string with
certainty, so it errs towards masking; the original text stays where it was collected
(`failures.error_text`) and is not changed.

`redact(text)` is the one entry point; `hosts=True` also masks fully qualified host names.
"""
from __future__ import annotations

import re

_PEM = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)",
                  re.S)
_RULES = (
    (_PEM, "<private-key>"),
    # scheme://user:password@host -> keep the shape, drop both
    (re.compile(r"(\b[a-z][\w+.-]*://)[^/\s:@]+:[^/\s@]+@", re.I), r"\1***:***@"),
    # JDBC / query-string credentials: ?password=x&user=y
    (re.compile(r"(?i)([?&;](?:password|passwd|pwd|secret|token|apikey|api_key|access_key|"
                r"accesskey|sig|signature|x-amz-signature|x-amz-security-token)=)[^&;\s\"']+"),
     r"\1***"),
    # HTTP headers
    (re.compile(r"(?im)^(\s*(?:authorization|proxy-authorization|cookie|set-cookie|x-api-key|"
                r"x-auth-token)\s*:\s*).*$"), r"\1***"),
    (re.compile(r"(?i)\b(bearer|basic)\s+[\w.~+/=-]{8,}"), r"\1 ***"),
    # name = value / name: value, where the name says secret
    (re.compile(r"(?i)\b([\w.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|"
                r"private[_-]?key|credential|session[_-]?key|client[_-]?secret)[\w.-]*)"
                r"(\"?\s*[=:]\s*\"?)[^\s\"',;&)]+"), r"\1\2***"),
    (re.compile(r"\beyJ[\w-]{5,}\.[\w-]{5,}\.[\w-]*"), "<jwt>"),
    (re.compile(r"\b(?:AKIA|ASIA|AIDA|AROA)[0-9A-Z]{16}\b"), "<access-key>"),
    # a 40-character base64-ish AWS secret key next to a mention of the word
    (re.compile(r"(?i)(aws[\w ._-]{0,20}(?:secret)[\w ._-]{0,20}[=:]\s*)[A-Za-z0-9/+=]{30,}"),
     r"\1***"),
    (re.compile(r"\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b"), "<email>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<ip>"),
    (re.compile(r"\b(?:[0-9a-f]{1,4}:){4,7}[0-9a-f]{1,4}\b", re.I), "<ip>"),
    # a long run of letters and digits with a digit in it: a key, a hash, a session id
    (re.compile(r"\b(?=[A-Za-z_-]*\d)[A-Za-z0-9+_-]{32,}={0,2}"), "<token>"),
)
_HOST = re.compile(r"\b(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.){2,}(?:[a-z]{2,})\b", re.I)
# names that are code, not hosts: class and package names are not masked
_CODE = re.compile(r"^(?:java|javax|org|com|io|net|scala|sun|jdk|py4j|pyspark|pyiceberg|"
                   r"botocore|boto3|requests|urllib3|psycopg2?|sqlalchemy|pymysql)\.", re.I)


def redact(text: str | None, limit: int | None = None, hosts: bool = False) -> str:
    """Return `text` with secrets masked, cut to `limit` characters when given.

    Args:
        hosts: also mask fully qualified host names (not Java or Python package paths).
    """
    out = text or ""
    for pattern, repl in _RULES:
        out = pattern.sub(repl, out)
    if hosts:
        out = _HOST.sub(lambda m: m.group(0) if _CODE.match(m.group(0)) else "<host>", out)
    return out[:limit] if limit else out
