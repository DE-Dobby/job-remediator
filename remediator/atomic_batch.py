"""Small immutable batches in a dedicated local PostgreSQL ledger."""

import json
from contextlib import closing
from pathlib import Path

import psycopg2
from psycopg2.extras import Json

from remediator import ledger

TARGET = "jr_atomic_batch"
SCOPE = {
    "kind": "jdbc_table",
    "identifier": TARGET,
    "write_mode": "append",
    "external_writes": "none",
    "rerun_safe": "no",
    "write_evidence": "off",
    "commit_check": None,
}
LIMIT = 4 * 1024 * 1024


def is_atomic(proof):
    return proof["contract"].get("target") == TARGET


def inspect(cur, proof):
    from remediator.verification import digest

    spec = proof["contract"]
    cur.execute("SET LOCAL statement_timeout = '5s'")
    cur.execute("""SELECT count(DISTINCT c.contype) FROM pg_constraint c JOIN pg_attribute a
                   ON a.attrelid=c.conrelid AND c.conkey=ARRAY[a.attnum]
                   WHERE c.conrelid='jr_atomic_batch'::regclass AND NOT c.condeferrable
                     AND ((c.contype='p' AND a.attname='business_key')
                       OR (c.contype='u' AND a.attname='request_id'))""")
    if cur.fetchone() != (2,):
        return "batch constraints unavailable"
    cur.execute(
        "SELECT business_key,input_version,request_id,records FROM jr_atomic_batch "
        "WHERE business_key=%s OR request_id=%s",
        (spec["business_key"], proof["request"]),
    )
    rows = cur.fetchall()
    if not rows:
        return "pristine"
    if len(rows) == 1:
        key, version, request, records = rows[0]
        if (
            key == spec["business_key"]
            and version == spec["version"]
            and records
            and digest(records) == spec["expected"]
        ):
            return "complete" if request == proof["request"] else "equivalent batch"
    return "business key or request conflict"


def read(proof):
    with closing(ledger.connect()) as conn, conn.cursor() as cur:
        conn.set_session(readonly=True)
        return inspect(cur, proof)


def publish(proof, records):
    """Storage primitive only. The scheduler wrapper owns retry admission."""
    from remediator.verification import digest

    spec = proof["contract"]
    if not records or digest(records) != spec["expected"]:
        raise ValueError("unexpected batch")
    with closing(ledger.connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            """INSERT INTO jr_atomic_batch(business_key,input_version,request_id,records)
                    VALUES (%s,%s,%s,%s) ON CONFLICT (business_key) DO NOTHING""",
            (spec["business_key"], spec["version"], proof["request"], Json(records)),
        )
        result = inspect(cur, proof)
        if result not in ("complete", "equivalent batch"):
            raise ValueError("conflicting batch")
    return result


def finish(proof, path):
    from remediator.verification import digest

    if Path(path).is_symlink() or not Path(path).is_file():
        return "missing batch"
    with open(path, "rb") as f:
        payload = f.read(LIMIT + 1)
    if len(payload) > LIMIT:
        return "oversized batch"
    records = json.loads(payload)
    if (
        not isinstance(records, list)
        or not records
        or digest(records) != proof["contract"]["expected"]
    ):
        return "batch mismatch"
    try:
        publish(proof, records)
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        # Only this narrow final operation can have an uncertain commit.
        proof["uncertain_batch"] = True
    return read(proof)


def history_matches(proof, writes):
    """Require the task record to agree with direct History Server evidence."""
    return (writes.get("state") == "none" and writes.get("code") == proof.get("prewrite"))


def retryable(proof):
    try:
        return (
            is_atomic(proof)
            and proof.get("uncertain_batch") is True
            and proof.get("prewrite") in ("no_write_query", "write_stage_not_started")
            and proof.get("rc") == 0
            and proof["result"] == "pristine"
            and read(proof) == "pristine"
        )
    except psycopg2.Error:
        return False
