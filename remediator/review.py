"""Opt-in browser confirmation for notification actions. GET never mutates state."""
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import urllib.parse
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from psycopg2.extras import Json

from remediator import config, core, dispatch, ledger, sidejudge

LABELS = {"approve": "Approve one retry", "appropriate": "Appropriate decision",
          "inappropriate": "Inappropriate decision"}


def origin():
    url = os.getenv("REMEDIATOR_REVIEW_URL", "").rstrip("/")
    parts = urllib.parse.urlsplit(url)
    if (parts.scheme == "https" or parts.scheme == "http" and parts.hostname == "127.0.0.1"):
        if parts.hostname and parts.username is None and url == f"{parts.scheme}://{parts.netloc}":
            return url
    return ""


def actors():
    return json.loads(os.getenv("REMEDIATOR_REVIEW_ACTORS", "{}"))


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def issue(conn, ev):
    if not origin() or not ev.decision_id or ev.incident_id:
        return {}
    row = dispatch.decision(conn, ev.decision_id)
    if (not row or row["mode"] == "observe" or row["scheduler"] != config.SCHEDULER
            or row["env"] != config.ENV or not row["current_attempt"]
            or (row["failure_id"], row["workflow_id"], row["task_id"], row["run_key"],
                row["attempt"]) != (ev.failure_id, ev.dag, ev.task, ev.run, ev.attempt)):
        return {}
    links = {}
    with conn.cursor() as cur:
        for purpose in LABELS:
            if purpose == "approve" and row["action"] != "escalate" and ev.kind != "held":
                continue
            token = secrets.token_urlsafe(32)
            cur.execute("""INSERT INTO review_action(digest,decision_id,target,purpose,expires_at)
                           VALUES (%s,%s,%s,%s,%s + interval '15 minutes')
                           ON CONFLICT DO NOTHING RETURNING purpose""",
                        (digest(token), ev.decision_id, Json(dispatch.target(row)), purpose,
                         row["decided_at"]))
            if cur.fetchone():
                links[purpose] = f"{origin()}/{purpose}/{token}"
    conn.commit()
    return links


def submit(conn, purpose, token, actor, key):
    expected = actors().get(actor)
    if (not origin() or not actor or not isinstance(expected, str) or len(expected) < 24
            or not hmac.compare_digest(expected.encode(), key.encode())):
        return "Unauthorized"
    code = digest(token)
    with conn.cursor() as cur:
        cur.execute("""SELECT decision_id, target FROM review_action
                       WHERE digest=%s AND purpose=%s AND used_at IS NULL""", (code, purpose))
        match = cur.fetchone()
        if not match:
            return "Unavailable"
        did, target = match
        cur.execute("SELECT decision_id FROM decision WHERE decision_id=%s FOR UPDATE", (did,))
        row = dispatch.decision(conn, did)
        if (not row or target != dispatch.target(row) or row["env"] != config.ENV
                or row["scheduler"] != config.SCHEDULER or row["mode"] == "observe"
                or not row["current_attempt"]):
            return "Unavailable"
        cur.execute("""UPDATE review_action SET actor=%s,used_at=clock_timestamp(),result=%s
                       WHERE digest=%s AND used_at IS NULL AND expires_at > clock_timestamp()
                       AND (purpose='approve' OR NOT EXISTS (
                         SELECT FROM review_action WHERE decision_id=%s AND purpose <> 'approve'
                         AND used_at IS NOT NULL)) RETURNING digest""",
                    (actor, "accepted" if purpose == "approve" else "feedback", code, did))
        if not cur.fetchone():
            return "Unavailable"
    conn.commit()
    if purpose != "approve":
        return "Feedback recorded"
    try:
        result = sidejudge._make(core.RunIdentity(**target), did, sidejudge.rerun,
                                 lambda _: None, approval=code)
    except Exception:
        result = "Dispatch unconfirmed. Inspect the ledger and Airflow."
    with conn.cursor() as cur:
        cur.execute("UPDATE review_action SET result=%s WHERE digest=%s", (result, code))
    conn.commit()
    return result


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *args):
        pass  # Never log action URLs.

    def reply(self, body, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'none'; form-action 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body.encode())

    def handle_action(self, post):
        m = re.fullmatch(r"/(approve|appropriate|inappropriate)/([\w-]{43})", self.path)
        if not m or not origin():
            return self.reply("Unavailable", 404)
        purpose, token = m.groups()
        with closing(ledger.connect()) as conn:
            if post:
                size = int(self.headers.get("Content-Length", "0"))
                if self.headers.get("Origin") != origin() or not 0 < size <= 4096:
                    return self.reply("Forbidden", 403)
                form = urllib.parse.parse_qs(self.rfile.read(size).decode())
                if form.get("confirm") != [purpose]:
                    return self.reply("Confirm explicitly", 400)
                result = submit(conn, purpose, token, form["actor"][0], form["key"][0])
                return self.reply(html.escape(result), 403 if result in (
                    "Unauthorized", "Unavailable") else 200)
            with conn.cursor() as cur:
                cur.execute("""SELECT decision_id,target FROM review_action
                               WHERE digest=%s AND purpose=%s AND used_at IS NULL
                               AND expires_at > clock_timestamp()""", (digest(token), purpose))
                match = cur.fetchone()
            if not match:
                return self.reply("Unavailable", 404)
            did, target = match
            self.reply(f"""<h1>{LABELS[purpose]}</h1>Decision {did}
                <pre>{html.escape(json.dumps(target, indent=2))}</pre>
                <form method="post"><label>Reviewer <input name="actor" required></label>
                <label>Review key <input type="password" name="key" required></label>
                <button name="confirm" value="{purpose}">{LABELS[purpose]}</button></form>""")

    def respond(self, post):
        try:
            self.handle_action(post)
        except (KeyError, ValueError):
            self.reply("Malformed request", 400)
        except Exception:
            self.reply("Unavailable. Check the audit log.", 503)

    def do_GET(self):
        self.respond(False)

    def do_POST(self):
        self.respond(True)


def serve(port):
    if not origin() or not actors():
        raise SystemExit("Configure REMEDIATOR_REVIEW_URL and REMEDIATOR_REVIEW_ACTORS")
    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        server.serve_forever()
