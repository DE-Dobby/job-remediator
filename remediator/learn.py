"""Keep new errors and how a person resolved them (docs/ontology.md, section 11).

    record_new      at judgment time: a failure with no catalogued exception becomes, or adds
                    to, a candidate Exception in the new-error inbox
    new_errors      `remediator errors new [--since]`: the inbox
    resolve         `remediator resolve <failure_id> --action ...`: what a person did
    observe_next    refresh outcomes for the first retry of the failed run
    confirm         attest that the action and output were checked on that input
    promote         `remediator errors promote`: a resolved candidate becomes a catalog entry
                    with provenance 'learned-from-resolution', approval pending
    export_training `remediator export training`: JSONL of allow-listed context, the
                    exception, its candidate fixes, the chosen fix and the outcome

Two rules that hold everywhere here: every text that is stored or exported has been through
redact() first (remediator/redact.py), and nothing in this module turns on a re-run: a
promoted entry's fix is retryable 'depends' (or 'no') and waits for a person's approval.
"""
from __future__ import annotations

import datetime
import json
import re

from remediator.redact import redact

CANDIDATE_PROJECT = "new-errors"
LEARNED_PROJECT = "learned"
ACTIONS = ("config_change", "code_fix", "data_fix", "infra_fix", "rerun_as_is", "ignore")
MAX_EXAMPLES = 5
IDENT_CHARS = 240
TEXT_CHARS = 600

_VARIABLE = (
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<*>"),
    (re.compile(r"\b0x[0-9a-f]+\b", re.I), "<*>"),
    (re.compile(r"\b[0-9a-f]{12,}\b", re.I), "<*>"),
    (re.compile(r"(?<![A-Za-z_])-?\d+(?:\.\d+)?(?![A-Za-z_])"), "<*>"),
    (re.compile(r"(?:/[\w.@=+-]+){3,}"), "<path>"),
    (re.compile(r"\b\w+-\w+-[\w-]*\d[\w-]*\b"), "<name>"),       # pod, app and run names
)


def normalise(error_class: str | None, error_text: str | None) -> str:
    """The identifier a new error is kept under: the exception class and the first line of
    its message with the parts that vary replaced by `<*>`, redacted and cut to size."""
    first = ""
    for line in (error_text or "").splitlines():
        if line.strip():
            first = line.strip()
            break
    first = redact(first, hosts=True)
    for pattern, repl in _VARIABLE:
        first = pattern.sub(repl, first)
    first = re.sub(r"(<\*>[\s,;:]*){2,}", "<*> ", first)
    first = re.sub(r"\s+", " ", first).strip()
    cls = (error_class or "").split(".")[-1]
    ident = f"{cls}: {first}" if cls and first else cls or first
    return ident[:IDENT_CHARS]


def _linked(cur, failure_id: int) -> int:
    cur.execute("SELECT count(*) FROM failure_exception fe JOIN exception_ref r USING (exception_id) "
                "WHERE fe.failure_id = %s AND r.status <> 'candidate'", (failure_id,))
    return cur.fetchone()[0]


def record_new(conn, failure_id: int, as_of) -> int | None:
    """Put a failure in the new-error inbox when no catalogued exception explains it.

    A failure is new when its error type is unknown, or when it carries an exception or error
    text and none of its names is in the catalog. A failure with no error text at all is not:
    there is nothing to remember. Idempotent per failure.

    Returns:
        the candidate's exception_id, or None.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT error_code, error_class, error_text FROM failures WHERE failure_id = %s",
                    (failure_id,))
        row = cur.fetchone()
        if not row:
            return None
        code, cls, text = row
        if not (cls or (text or "").strip()) or _linked(cur, failure_id):
            conn.commit()
            return None
        ident = normalise(cls, text)
        if not ident:
            conn.commit()
            return None
        # Promotion changes the project, so the original inbox upsert no longer
        # finds this template. Link a recurrence without changing its approval.
        cur.execute("""SELECT exception_id, status FROM exception_ref
                       WHERE project IN (%s, %s) AND version = '-' AND identifier = %s
                       ORDER BY (status = 'promoted') DESC LIMIT 1 FOR UPDATE""",
                    (CANDIDATE_PROJECT, LEARNED_PROJECT, ident))
        learned = cur.fetchone()
        if learned and learned[1] == "promoted":
            eid = learned[0]
            cur.execute("""INSERT INTO failure_exception (failure_id, exception_id, observed_at)
                           VALUES (%s, %s, %s) ON CONFLICT DO NOTHING""", (failure_id, eid, as_of))
            if cur.rowcount:
                cur.execute("""UPDATE exception_ref SET seen_count = seen_count + 1,
                                   last_seen = GREATEST(last_seen, %s)
                               WHERE exception_id = %s""", (as_of, eid))
            conn.commit()
            return eid
        cur.execute("""
            INSERT INTO exception_ref (project, version, identifier, error_code, rerun, review,
                                       provenance, confidence, status, first_seen, last_seen,
                                       seen_count, example_failure_ids, example_text)
            VALUES (%s, '-', %s, NULL, 'depends', 'needs-evidence', 'needs-evidence', 'low',
                    'candidate', %s, %s, 1, ARRAY[%s]::bigint[], %s)
            ON CONFLICT (project, version, identifier) DO UPDATE SET
              first_seen = LEAST(exception_ref.first_seen, EXCLUDED.first_seen),
              last_seen = GREATEST(exception_ref.last_seen, EXCLUDED.last_seen),
              seen_count = exception_ref.seen_count
                           + CASE WHEN %s = ANY(exception_ref.example_failure_ids) THEN 0 ELSE 1 END,
              example_failure_ids = CASE
                  WHEN %s = ANY(exception_ref.example_failure_ids)
                    OR cardinality(exception_ref.example_failure_ids) >= %s
                  THEN exception_ref.example_failure_ids
                  ELSE exception_ref.example_failure_ids || %s::bigint END
            RETURNING exception_id""",
                    (CANDIDATE_PROJECT, ident, as_of, as_of, failure_id,
                     redact(text, TEXT_CHARS, hosts=True), failure_id, failure_id, MAX_EXAMPLES,
                     failure_id))
        eid = cur.fetchone()[0]
        cur.execute("""INSERT INTO failure_exception (failure_id, exception_id, observed_at)
                       VALUES (%s, %s, %s) ON CONFLICT DO NOTHING""", (failure_id, eid, as_of))
    conn.commit()
    return eid


def _since(value: str | None, now: datetime.datetime | None = None):
    """'3d', '12h', '30m' or an ISO date/time -> a datetime, or None."""
    if not value:
        return None
    m = re.fullmatch(r"(\d+)([dhm])", value.strip())
    if m:
        n, unit = int(m.group(1)), m.group(2)
        delta = {"d": datetime.timedelta(days=n), "h": datetime.timedelta(hours=n),
                 "m": datetime.timedelta(minutes=n)}[unit]
        return (now or datetime.datetime.now(datetime.timezone.utc)) - delta
    t = datetime.datetime.fromisoformat(value)
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def new_errors(conn, since: str | None = None) -> list[dict]:
    """The inbox: candidate exceptions, most recently seen first."""
    t = _since(since)
    with conn.cursor() as cur:
        cur.execute("""
            SELECT r.exception_id, r.identifier, r.first_seen, r.last_seen, r.seen_count,
                   r.example_failure_ids, r.status,
                   (SELECT count(*) FROM resolution x WHERE x.exception_id = r.exception_id)
            FROM exception_ref r
            WHERE r.status = 'candidate' AND (%s::timestamptz IS NULL OR r.last_seen >= %s)
            ORDER BY r.last_seen DESC, r.exception_id""", (t, t))
        rows = cur.fetchall()
    conn.commit()
    keys = ("exception_id", "identifier", "first_seen", "last_seen", "count",
            "example_failure_ids", "status", "resolutions")
    return [dict(zip(keys, r)) for r in rows]


def render_new(rows: list[dict]) -> str:
    if not rows:
        return "no new errors"
    L = [f"{'id':>5} {'count':>5} {'last seen':<20} {'resolved':>8}  template (example failures)"]
    for r in rows:
        last = r["last_seen"].strftime("%Y-%m-%d %H:%M:%S") if r["last_seen"] else ""
        L.append(f"{r['exception_id']:>5} {r['count']:>5} {last:<20} {r['resolutions']:>8}  "
                 f"{r['identifier']}  {r['example_failure_ids']}")
    return "\n".join(L)


def resolve(conn, failure_id: int, action: str, note: str = "", link: str = "",
            by: str = "", key: str = "", old: str = "", new: str = "") -> int:
    """Record what a person did about a failure. Returns the resolution_id.

    Raises:
        ValueError: the action is not one of ACTIONS, there is no such failure, or a config
            change names no key.
    """
    if action not in ACTIONS:
        raise ValueError(f"action must be one of {', '.join(ACTIONS)}")
    if action == "config_change" and not key:
        raise ValueError("a config_change needs --key (and usually --old and --new)")
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM failures WHERE failure_id = %s", (failure_id,))
        if not cur.fetchone():
            raise ValueError(f"no failure {failure_id}")
        cur.execute("""SELECT fe.exception_id FROM failure_exception fe
                       JOIN exception_ref r USING (exception_id) WHERE fe.failure_id = %s
                       ORDER BY (r.status = 'candidate') DESC, fe.exception_id LIMIT 1""",
                    (failure_id,))
        row = cur.fetchone()
        eid = row[0] if row else None
        cur.execute("""
            INSERT INTO resolution (failure_id, exception_id, action_kind, config_key, old_value,
                                    new_value, note, link, resolved_by, resolved_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp()) RETURNING resolution_id""",
                    (failure_id, eid, action, redact(key, 200) or None,
                     redact(old, 200) or None, redact(new, 200) or None,
                     redact(note, 2000, hosts=True) or None, redact(link, 500) or None,
                     redact(by, 100, hosts=False) or "unknown"))
        rid = cur.fetchone()[0]
    conn.commit()
    return rid


def observe_next(conn) -> int:
    """Recompute cached retry results after a backfill. Live attempts refresh on write."""
    with conn.cursor() as cur:
        cur.execute("SELECT refresh_resolution_outcomes(NULL)")
        n = cur.fetchone()[0]
    conn.commit()
    return n


def confirm(conn, resolution_id: int, attempt_id: int, *, verified: bool,
            reviewed_by: str) -> None:
    """Attest the action ran on the failed input and record its business result.

    The caller checks input identity and the resulting data. False means the
    checked repair failed, not that the reviewer lacks evidence. An identical
    repeat is harmless. A different review cannot silently overwrite one.
    """
    reviewer = redact(reviewed_by, 100, hosts=True).strip()
    if type(verified) is not bool or not reviewer or reviewer.lower() == "unknown":
        raise ValueError("an explicit verdict and a named reviewer are required")
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE resolution x
               SET verified = %s, reviewed_by = %s,
                   reviewed_at = COALESCE(x.reviewed_at, clock_timestamp())
              FROM resolution_observation o
             WHERE x.resolution_id = %s AND x.resolution_id = o.resolution_id
               AND x.observed_attempt_id = %s AND x.observed_attempt_id = o.observed_attempt_id
               AND x.next_run_succeeded = o.next_run_succeeded
               AND o.action_matches AND o.ended_at <= clock_timestamp()
               AND (NOT %s OR o.next_run_succeeded)
               AND (x.verified IS NULL OR (x.verified = %s AND x.reviewed_by = %s))
               AND NOT EXISTS (SELECT 1 FROM resolution rival
                               WHERE rival.failure_id = x.failure_id
                                 AND rival.resolution_id <> x.resolution_id)
            RETURNING x.resolution_id""",
                    (verified, reviewer, resolution_id, attempt_id, verified, verified, reviewer))
        found = cur.fetchone()
    conn.commit()
    if not found:
        raise ValueError("a matching retry, a single applied action and a consistent review "
                         "are required")


def _direction(old: str | None, new: str | None) -> str | None:
    def num(v):
        m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([kmgt]?)b?\s*", (v or "").lower())
        if not m:
            return None
        return float(m.group(1)) * {"": 1, "k": 1e3, "m": 1e6, "g": 1e9, "t": 1e12}[m.group(2)]
    a, b = num(old), num(new)
    if a is None or b is None or a == b:
        return None
    return "up" if b > a else "down"


def _kind_of(url: str) -> str:
    u = url.lower()
    if "issues.apache.org" in u or "/jira/" in u or "atlassian.net" in u:
        return "jira"
    if "github.com" in u:
        return "github"
    if "stackoverflow.com" in u:
        return "so"
    return "docs"


def promote(conn, exception_id: int | None = None) -> list[dict]:
    """Turn resolved candidates into catalog entries awaiting approval.

    A candidate with at least one resolution becomes status 'promoted', project 'learned',
    provenance 'learned-from-resolution', approval 'pending', with one fix taken from its
    resolutions: the settings change a person made (an adjust of that key, retryable
    'depends'), or an escalate. Nothing here says a re-run is safe or turns one on: the
    fix is retryable 'depends' (or 'no'), rerun_safety 'unsafe', and the entry waits for
    approval (`approve`). Confidence needs two matching, verified resolutions to reach
    'medium'. Conflicting actions require manual review.

    Returns:
        what was promoted: [{exception_id, identifier, action, knob, confidence}].
    """
    out = []
    with conn.cursor() as cur:
        cur.execute("""SELECT r.exception_id, r.identifier FROM exception_ref r
                       WHERE r.status = 'candidate' AND (%s::bigint IS NULL OR r.exception_id = %s)
                         AND EXISTS (SELECT 1 FROM resolution x WHERE x.exception_id = r.exception_id)
                         AND NOT EXISTS (SELECT 1 FROM exception_ref other
                                         WHERE other.project = %s AND other.version = r.version
                                           AND other.identifier = r.identifier)
                       ORDER BY r.exception_id FOR UPDATE""",
                    (exception_id, exception_id, LEARNED_PROJECT))
        for eid, ident in cur.fetchall():
            cur.execute("""SELECT x.action_kind, x.config_key, x.old_value, x.new_value, x.link,
                                  fb.verified
                           FROM resolution x LEFT JOIN resolution_feedback fb USING (resolution_id)
                           WHERE x.exception_id = %s ORDER BY x.resolution_id""", (eid,))
            res = cur.fetchall()
            kind, key, old, new = res[0][:4]
            same = len({r[:4] for r in res}) == 1
            if (same and kind == "config_change" and key and old and new and old != new
                    and all(r[5] is not False for r in res)):
                action, knob = "adjust", key
                direction = _direction(old, new)
                retryable, safety = "depends", "unsafe"
            else:
                action, knob, direction = "escalate", "", None
                retryable, safety = "no", "n/a"
            conf = "medium" if same and len(res) >= 2 and all(r[5] for r in res) else "low"
            cur.execute("""UPDATE exception_ref SET project = %s, status = 'promoted',
                                  provenance = 'learned-from-resolution', confidence = %s,
                                  approval = 'pending', review = NULL, rerun = %s
                           WHERE exception_id = %s""",
                        (LEARNED_PROJECT, conf, "with_change" if action == "adjust" else "no", eid))
            cur.execute("""INSERT INTO exception_fix (exception_id, action, knob, direction,
                               retryable, rerun_safety, provenance, confidence)
                           VALUES (%s,%s,%s,%s,%s,%s,'learned-from-resolution',%s)
                           ON CONFLICT (exception_id, action, knob) DO NOTHING""",
                        (eid, action, knob, direction, retryable, safety, conf))
            for r in res:
                if r[4] and r[4].startswith("http"):
                    cur.execute("""INSERT INTO exception_evidence (exception_id, url, kind, relation)
                                   VALUES (%s,%s,%s,'resolved') ON CONFLICT DO NOTHING""",
                                (eid, r[4], _kind_of(r[4])))
            out.append({"exception_id": eid, "identifier": ident, "action": action,
                        "knob": knob or None, "confidence": conf})
    conn.commit()
    return out


def approve(conn, exception_id: int, reject: bool = False) -> bool:
    """A person's approval (or rejection) of a promoted entry. It changes nothing else:
    approval makes the entry citable as a known fix, not a re-run."""
    with conn.cursor() as cur:
        cur.execute("""UPDATE exception_ref SET approval = %s
                       WHERE exception_id = %s AND status = 'promoted'""",
                    ("rejected" if reject else "approved", exception_id))
        ok = cur.rowcount == 1
    conn.commit()
    return ok


def export_training(conn, since: str | None = None) -> list[dict]:
    """One record per resolution: allow-listed error context, the exception, its candidate
    fixes, the fix the person chose and the outcome. Every text is redacted again here."""
    t = _since(since)
    with conn.cursor() as cur:
        cur.execute("""
            SELECT x.resolution_id, x.failure_id, x.exception_id, x.action_kind, x.config_key,
                   x.old_value, x.new_value, x.note, x.link, x.resolved_at, obs.next_run_succeeded,
                   feedback.verified,
                   f.error_code, f.failure_mode, f.error_class, f.error_text,
                   r.project, r.version, r.identifier, r.status, r.provenance, r.approval
            FROM resolution x JOIN failures f USING (failure_id)
            JOIN resolution_observation obs ON obs.resolution_id = x.resolution_id
            LEFT JOIN resolution_feedback feedback ON feedback.resolution_id = x.resolution_id
            LEFT JOIN exception_ref r ON r.exception_id = x.exception_id
            WHERE (%s::timestamptz IS NULL OR x.resolved_at >= %s)
            ORDER BY x.resolution_id""", (t, t))
        rows = cur.fetchall()
        out = []
        for (rid, fid, eid, kind, key, old, new, note, link, at, ok, verified, code, mode, cls, text,
             proj, ver, ident, status, prov, appr) in rows:
            fixes = []
            if eid:
                cur.execute("""SELECT action, knob, direction, retryable, provenance, confidence
                               FROM exception_fix WHERE exception_id = %s ORDER BY fix_id""", (eid,))
                fixes = [{"action": a, "knob": k or None, "direction": d, "retryable": rt,
                          "provenance": pv, "confidence": cf}
                         for a, k, d, rt, pv, cf in cur.fetchall()]
            out.append({
                "resolution_id": rid,
                "context": {"error_code": code, "failure_mode": mode,
                            "error_class": redact(cls, 200, hosts=True),
                            "error_text": redact(text, TEXT_CHARS, hosts=True)},
                "exception": None if not eid else {
                    "project": proj, "version": ver, "identifier": ident, "status": status,
                    "provenance": prov, "approval": appr},
                "candidate_fixes": fixes,
                "chosen_fix": {"action": kind, "key": redact(key, 200) or None,
                               "old": redact(old, 200) or None, "new": redact(new, 200) or None,
                               "note": redact(note, 2000, hosts=True) or None,
                               "link": redact(link, 500) or None},
                "outcome": {"next_run_succeeded": ok, "verified": verified,
                            "resolved_at": at.isoformat()},
            })
    conn.commit()
    return out


def to_jsonl(records: list[dict]) -> str:
    return "".join(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n" for r in records)
