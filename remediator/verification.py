"""Observed Iceberg appends, explicit final writes and read-only reconciliation."""

from __future__ import annotations

import hashlib
import json
import os
import re
import socket
import stat
import subprocess
import sys
import time
import uuid
from contextlib import closing
from pathlib import Path

from remediator import atomic_batch, config, ledger

SCOPE = {
    "kind": "iceberg_table",
    "write_mode": "append",
    "external_writes": "none",
    "commit_check": "iceberg",
    "write_evidence": "on",
    "rerun_safe": "no",
}


class ContractRequired(ValueError):
    """A duplicate submission or missing retry contract."""


def digest(rows):
    """Canonical multiset of full flat JSON records, including multiplicities."""
    encoded = []
    for row in rows:
        if (
            not row
            or not all(isinstance(k, str) for k in row)
            or any(type(v) not in (str, int, bool, type(None)) for v in row.values())
        ):
            raise ValueError("unsupported record")
        encoded.append(json.dumps(row, sort_keys=True, separators=(",", ":")))
    return hashlib.sha256("\n".join(sorted(encoded)).encode()).hexdigest()


def collect_observation(proof, path, apps):
    """Read exactly one matching start/end pair from the per-submission driver."""
    try:
        if not path.exists():
            return
        proof["observation_error"] = True
        if not stat.S_ISREG(path.lstat().st_mode):
            return
        with path.open("rb") as stream:
            data = stream.read(8193)
        if len(data) > 8192:
            return
        start, end = [
            json.loads(line, object_pairs_hook=_unique_fields) for line in data.splitlines()
        ]
        if not isinstance(start, dict) or not isinstance(end, dict):
            return
        rows = end.pop("rows", None)
        if (
            type(rows) is not int
            or rows < 0
            or start != end
            or set(start) - {"app", "request", "target", "token", "version"}
            or not all(type(v) is str and v for v in start.values())
            or start.get("request") != proof["request"]
            or start.get("target") != proof["contract"]["target"]
            or not re.fullmatch("[0-9a-f]{64}", start.get("token", ""))
            or not start.get("app")
            or (apps and apps != {start["app"]})
        ):
            return
        proof["observation"] = dict(start, rows=rows)
        del proof["observation_error"]
    except (OSError, ValueError, RecursionError):
        proof["observation_error"] = True


def presence(table, proof):
    """Evidence of a new current append, not an exact content guarantee."""
    meta = table.metadata
    snap = table.current_snapshot()
    totals = (
        snap.summary.additional_properties
        if snap
        else {"total-records": "0", "total-data-files": "0"}
    )
    total = totals.get("total-records")
    current = {
        "uuid": str(meta.table_uuid),
        "snapshot": meta.current_snapshot_id,
        "total": total,
        "files": totals.get("total-data-files"),
        "sequence": getattr(meta, "last_sequence_number", 0),
    }
    if "baseline" not in proof:
        return current
    before = proof["baseline"]
    app = proof.get("app")
    if not app or current["uuid"] != before["uuid"]:
        return "application or table unverified"
    expected = proof["expected_rows"]
    measured = proof.get("observation")
    if proof.get("observation_error") or (measured and measured["app"] != app):
        return "conflicting or incomplete write observation"
    if current == before:
        if proof.get("rc"):
            return "pristine" if not meta.snapshots and not meta.snapshot_log else "unchanged"
        if expected == 0:
            return "complete"
        return "missing output" if expected else "output intent unverified"
    if not snap or snap.parent_snapshot_id != before["snapshot"]:
        return "concurrent or unexpected snapshot"
    summary = snap.summary.additional_properties
    if (
        snap.summary.operation.value != "append"
        or summary.get("spark.app.id") != app
        or summary.get("app-id", app) != app
        or summary.get("jr-request", proof["request"]) != proof["request"]
    ):
        return "writer unverified"
    count = int(summary.get("added-records", "0")) if "added-records" in summary else None
    if measured:
        if (
            summary.get("jr-request") != proof["request"]
            or summary.get("jr-observation") != measured["token"]
            or summary.get("jr-input") != measured.get("version")
        ):
            return "write observation mismatch"
        if measured["rows"] == 0:
            if (
                count not in (0, None)
                or any(
                    not str(current[k]).isdecimal() or before.get(k) != current[k]
                    for k in ("files", "total")
                )
                or any(
                    int(summary.get(key, 0)) != 0
                    for key in (
                        "added-data-files",
                        "deleted-data-files",
                        "deleted-records",
                        "added-delete-files",
                        "removed-delete-files",
                        "added-position-deletes",
                        "added-equality-deletes",
                    )
                )
            ):
                return "zero-row write contradicted"
            return "complete"
        if measured["rows"] != count:
            return "observed row count mismatch"
    if count is None or count < 0:
        return "row count unverified"
    if expected is None:
        return "complete" if count else "output intent unverified"
    if count == 0 and expected:
        return "missing output"
    return "complete" if count == expected else "row count mismatch"


class DeclarationHeld(ContractRequired):
    """A reserved submission failed its preflight."""


def begin_declared(run, outputs, expected, deploy_mode):
    from dataclasses import replace

    output = outputs[0]
    proof = {
        "presence_only": True,
        "request": uuid.uuid4().hex,
        "result": "unverified",
        "expected_rows": expected,
        "outputs": outputs,
        "contract": {"target": output["identifier"], "seconds": 10},
    }
    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        save(conn, ids, run, proof, reserve=True)

        def reject(reason):
            proof["result"] = reason
            save(conn, ids, run, proof)
            raise DeclarationHeld(reason)

        if deploy_mode != "client":
            reject("declared append requires a synchronous client")
        if (
            len(outputs) != 1
            or output["kind"] != "iceberg_table"
            or output["commit_check"] != "iceberg"
            or config.commit_check_command("iceberg")
            or output.get("external_writes") != "none"
        ):
            reject("unsupported append declaration")
        baseline = probe(proof)
        if not isinstance(baseline, dict):
            reject("append baseline unavailable")
        proof["baseline"] = baseline
        if run.attempt > 1:
            prev = ledger.verification_for(conn, ids, replace(run, attempt=run.attempt - 1))
            if (
                not prev
                or not prev.get("presence_only")
                or prev.get("prewrite") not in ("no_write_query", "write_stage_not_started")
                or prev["result"] != "pristine"
                or prev["baseline"] != baseline
                or prev["outputs"] != outputs
                or prev["expected_rows"] != expected
                or not execution_checked(conn, ids, run)
            ):
                reject("append retry not checked or contract changed")
        save(conn, ids, run, proof)
    return proof


def check_declared(run, proof, app, rc, history, emit):
    proof.update(app=app, rc=rc)
    target = proof["contract"]["target"]
    observed = (history or {}).get("sql_writes") or []
    writes = (history or {}).get("write_evidence") or {}
    result = probe(proof) if rc is not None else "driver termination unverified"
    if rc and writes.get("state") == "none":
        proof["prewrite"] = writes.get("code")
    if set(map(tuple, observed)) - {("iceberg_table", target)}:
        result = "undeclared Spark write"
    elif rc and result == "complete":
        result = "append observed after failure"
    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        if ledger.job_outputs(conn, ids.job_id, ledger.now(conn)) != proof["outputs"]:
            result = "output declaration changed"
        proof["result"] = result
        save(conn, ids, run, proof)
    emit(f"remediator: declared append presence {result}")
    return 0 if result == "complete" else rc or 1


def inspect_table(proof):
    from remediator.iceberg_check import _load_catalog

    spec = proof["contract"]
    catalog, *name = spec["target"].split(".")
    table = _load_catalog(catalog).load_table(tuple(name))
    meta = table.metadata
    if proof.get("presence_only"):
        return presence(table, proof)
    if str(meta.table_uuid) != spec["table_uuid"]:
        return "table replaced"
    if (
        not meta.snapshots
        and not meta.snapshot_log
        and meta.current_snapshot_id is None
        and not getattr(meta, "last_sequence_number", 0)
    ):
        return "pristine"
    snap = table.current_snapshot()
    if (
        getattr(meta, "last_sequence_number", 1) != 1
        or len(meta.snapshots) != 1
        or len(meta.snapshot_log) != 1
        or not snap
        or snap.parent_snapshot_id is not None
        or snap.summary.operation.value != "append"
    ):
        return "multiple or unexpected snapshots"
    summary = snap.summary.additional_properties
    if (
        summary.get("jr-request") != proof["request"]
        or summary.get("jr-input") != spec["version"]
        or not proof.get("app")
        or summary.get("spark.app.id") != proof["app"]
        or summary.get("app-id", proof["app"]) != proof["app"]
    ):
        return "writer or input unverified"
    rows = table.scan(snapshot_id=snap.snapshot_id).to_arrow().to_pylist()
    if not rows or digest(rows) != spec["expected"]:
        return "output multiset mismatch"
    table.refresh()
    if (
        table.current_snapshot() != snap
        or str(table.metadata.table_uuid) != spec["table_uuid"]
        or len(table.metadata.snapshots) != 1
        or len(table.metadata.snapshot_log) != 1
        or getattr(table.metadata, "last_sequence_number", 1) != 1
    ):
        return "table changed during scan"
    return "complete"


UNAVAILABLE = "verification unavailable or timed out"
MAX_READS = 30


def active_budget(seconds):
    cap = int(os.getenv("REMEDIATOR_ACTIVE_VERIFY_S", str(seconds)))
    if not 2 <= cap <= 120:
        raise ValueError("invalid active verification limit")
    return min(seconds, cap)


def reconcile(attempt_id):
    """One independent read. It never grants a retry or changes scheduler state."""
    with closing(ledger.connect()) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("SELECT verification FROM attempt WHERE attempt_id=%s", (attempt_id,))
            row = cur.fetchone()
    if not row or not row[0] or not row[0].get("contract"):
        raise ContractRequired("no recorded output contract")
    proof = row[0]
    fenced = (
        not proof.get("presence_only")
        and not atomic_batch.is_atomic(proof)
        and proof.get("rc")
        and receipt_matches(proof)
    )
    if proof.get("presence_only") and "baseline" not in proof:
        raise ContractRequired("no recorded baseline")
    seen = probe(proof)
    if seen == "pristine" and fenced:
        seen = "rejection observed"
    observed_at = time.time()
    return {
        "recorded": proof["result"],
        "presence_only": proof.get("presence_only", False),
        "observed": seen,
        "request": proof["request"],
        "target": proof["contract"]["target"],
        "version": proof["contract"].get("version"),
        "active_seconds": proof.get("active_seconds"),
        "within_review_window": observed_at <= proof.get("review_until", 0),
        "observed_at": observed_at,
        "read_only": True,
    }


class Reader:
    """Reuse imports across one submission, never a table or catalog handle."""

    process = None
    channel = None

    def close(self):
        if self.channel is not None:
            self.channel.close()
            self.channel = None
        if self.process is not None:
            if self.process.poll() is None:
                self.process.kill()
            self.process.wait()
            self.process = None

    def read(self, proof, *, preflight=False, wait=False):
        seconds = proof["contract"]["seconds"]
        deadline = time.monotonic() + (active_budget(seconds) if wait else seconds)

        def remaining():
            # Leave time for forced cleanup, including on startup or scan stalls.
            left = deadline - time.monotonic() - 0.1
            if left <= 0:
                raise TimeoutError
            return left

        try:
            if self.process is None:
                self.channel, peer = socket.socketpair()
                with peer:
                    self.process = subprocess.Popen(
                        [sys.executable, "-m", "remediator.verification"],
                        stdin=peer,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
            payload = json.dumps([proof, preflight, wait, deadline]).encode() + b"\n"
            self.channel.settimeout(remaining())
            self.channel.sendall(payload)
            response = b""
            while not response.endswith(b"\n"):
                self.channel.settimeout(remaining())
                part = self.channel.recv(512)
                if not part or len(response) + len(part) > 512:
                    raise ValueError("invalid verifier response")
                response += part
            result = json.loads(response)
            if preflight and result == "pristine" and time.monotonic() < deadline:
                return result
            if self.process.wait(timeout=remaining()) != 0:
                result = UNAVAILABLE
        except (OSError, subprocess.TimeoutExpired, ValueError):
            result = UNAVAILABLE
        self.close()
        return result if time.monotonic() < deadline else UNAVAILABLE


def probe(proof, wait=False):
    if atomic_batch.is_atomic(proof):
        return atomic_batch.read(proof)
    with closing(Reader()) as reader:
        return reader.read(proof, wait=wait)


def save(conn, ids, run, proof, reserve=False):
    with conn.cursor() as cur:
        cur.execute(
            """UPDATE attempt SET verification=%s
                       WHERE job_run_id=%s AND generation=%s AND try_number=%s
                       AND state='SUBMITTED' AND verification->>'request' IS NOT DISTINCT FROM %s""",
            (
                json.dumps(proof),
                ids.job_run_id,
                run.generation,
                run.attempt,
                None if reserve else proof["request"],
            ),
        )
        if cur.rowcount != 1:
            raise ContractRequired("attempt unavailable or already submitted")
    conn.commit()


def matches(outputs, proof):
    return (
        len(outputs or []) == 1
        and outputs == proof["outputs"]
        and outputs[0]["identifier"] == proof["contract"].get("target")
        and (atomic_batch.SCOPE if atomic_batch.is_atomic(proof) else SCOPE).items()
        <= outputs[0].items()
    )


def absence(proof, outputs):
    """A trusted independent coordinator can certify permanent rejection."""
    if not matches(outputs, proof) or proof["result"] != "pristine" or not proof.get("rc"):
        return False
    return receipt_matches(proof) and probe(proof) == "pristine"


def _unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate receipt field")
    return result


def receipt_matches(proof):
    directory = os.getenv("REMEDIATOR_FINAL_RECEIPTS")
    if not directory or not re.fullmatch("[a-f0-9]{32}", proof["request"]):
        return False
    path = Path(directory) / (proof["request"] + ".json")
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
            info = os.fstat(f.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
                return False
            payload = f.read(65537)
            if len(payload) != info.st_size:
                return False
            receipt = json.loads(payload, object_pairs_hook=_unique_fields)
    except (OSError, ValueError, RecursionError):
        return False
    expected = {
        "request": proof["request"],
        "contract": proof["contract"],
        "state": "terminal_absent_fenced_exclusive",
    }
    return json.dumps(receipt, sort_keys=True) == json.dumps(expected, sort_keys=True)


def execution_checked(conn, ids, run):
    with conn.cursor() as cur:
        cur.execute(
            """SELECT FROM attempt a JOIN failures f USING (attempt_id)
                        JOIN decision d USING (failure_id) JOIN dispatch_audit x ON x.decision_id=d.decision_id
                        WHERE a.job_run_id=%s AND a.generation=%s AND a.try_number=%s
                        AND x.via='before_execute' AND x.allowed""",
            (ids.job_run_id, run.generation, run.attempt - 1),
        )
        return cur.fetchone() is not None


def prepare(run, contract, deploy_mode, reader):
    from dataclasses import replace

    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        outputs = ledger.job_outputs(conn, ids.job_id, ledger.now(conn))
        proof = {
            "request": uuid.uuid4().hex,
            "outputs": outputs,
            "result": "unverified",
            "contract": {},
        }
        save(conn, ids, run, proof, reserve=True)
        atomic = contract.get("target") == atomic_batch.TARGET
        identity = "business_key" if atomic else "table_uuid"
        if (
            deploy_mode != "client"
            or config.commit_check_command("iceberg")
            or run.attempt < 1
            or run.job_kind != "batch"
            or run.job_type != "spark"
            or run.generation
            or set(contract)
            != {
                "run_key",
                "version",
                "target",
                identity,
                "expected",
                "seconds",
                "exclusive_final_append",
            }
            or contract["run_key"] != run.run_key
            or contract["exclusive_final_append"] is not True
            or type(contract["seconds"]) is not int
            or not 2 <= contract["seconds"] <= 120
            or not all(
                isinstance(contract[k], str) and contract[k].strip()
                for k in ("version", "target", identity, "expected")
            )
            or not re.fullmatch("[0-9a-f]{64}", contract["expected"])
            or (not atomic and len(contract["target"].split(".")) < 3)
            or (atomic and contract["expected"] == digest([]))
        ):
            raise ValueError("invalid verification contract")
        active_budget(contract["seconds"])
        proof["contract"] = dict(contract)
        if not matches(outputs, proof):
            raise ValueError("one reviewed exclusive output required")
        if run.attempt > 1:
            prev = ledger.verification_for(conn, ids, replace(run, attempt=run.attempt - 1))
            if (
                not execution_checked(conn, ids, run)
                or not prev
                or prev["contract"] != contract
                or prev["outputs"] != outputs
            ):
                raise ValueError("retry not checked or contract changed")
            # The preflight below rechecks the same table after the receipt.
            if atomic:
                if not atomic_batch.retryable(prev):
                    raise ValueError("batch no longer pending")
            elif prev.get("authority"):
                if not receipt_matches(prev):
                    raise ValueError("final receipt unavailable")
            elif prev.get("prewrite") not in ("no_write_query", "write_stage_not_started"):
                raise ValueError("missing pre-write proof")
        if atomic:
            if atomic_batch.read(proof) not in ("pristine", "equivalent batch"):
                raise ValueError("conflicting business key")
        elif reader.read(proof, preflight=True) != "pristine":
            raise ValueError("target not pristine or unavailable")
        save(conn, ids, run, proof)
        return proof


def finish_batch(run, proof, history, path, emit):
    result = "computation failed or unexpected write"
    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        outputs = ledger.job_outputs(conn, ids.job_id, ledger.now(conn))
        writes = (history or {}).get("write_evidence") or {}
        if (
            matches(outputs, proof)
            and proof["rc"] == 0
            and proof["app"]
            and not (history or {}).get("sql_writes")
            and writes.get("state") not in ("started", "finished")
        ):
            result = atomic_batch.finish(proof, path)
            if result in ("complete", "equivalent batch"):
                proof["outcome"] = "batch confirmed" if result == "complete" else result
                result = "complete"
        proof["result"] = result
        save(conn, ids, run, proof)
    emit(f"remediator: atomic output {proof.get('outcome', result)}")
    return 0 if result == "complete" else proof["rc"] or 1


def finish(run, proof, app, rc, emit, lines, history, reader, batch_path=None):
    proof.update(app=app, rc=rc)
    writes = (history or {}).get("write_evidence") or {}
    if (
        rc is not None
        and app
        and writes.get("state") == "none"
        and writes.get("code") in ("no_write_query", "write_stage_not_started")
    ):
        proof["prewrite"] = writes["code"]
    if atomic_batch.is_atomic(proof):
        return finish_batch(run, proof, history, batch_path, emit)
    start = time.monotonic()
    proof["review_until"] = time.time() + proof["contract"]["seconds"]
    result = reader.read(proof, wait=True) if rc is not None else UNAVAILABLE
    proof["active_seconds"] = round(time.monotonic() - start, 3)
    if result == "fenced pristine":
        proof["authority"] = True
        result = "pristine"
    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        outputs = ledger.job_outputs(conn, ids.job_id, ledger.now(conn))
        observed = (history or {}).get("sql_writes") or []
        if rc is None:
            result = "driver termination unverified"
        elif set(map(tuple, observed)) - {("iceberg_table", proof["contract"]["target"])}:
            result = "undeclared Spark write"
        elif not matches(outputs, proof):
            result = "output declaration changed"
        if result == "pristine" and rc == 0:
            result = "missing output"
            if proof["contract"]["expected"] == digest([]):
                marker = f"JR_EMPTY {proof['request']} {proof['contract']['version']}"
                result = "complete" if app and marker in lines else "empty input unverified"
        proof["result"] = result
        if result == "complete":
            proof["outcome"] = (
                "original confirmed" if rc else "retry verified" if run.attempt > 1 else "verified"
            )
        elif result == "pristine" and not proof.get("authority") and not proof.get("prewrite"):
            emit(
                "remediator: unresolved append, compare request and snapshot or verify "
                "permanent rejection and exclusive fence before retry"
            )
        save(conn, ids, run, proof)
    emit(f"remediator: output verification {proof.get('outcome', result)} (driver rc={rc})")
    return 0 if result == "complete" else rc or 1


def observe(data, poll, deadline):
    # Reserve time for the final read, Arrow conversion and process shutdown.
    stop = deadline - min(1.0, data["contract"]["seconds"] / 4)
    # Fast initial checks, then distribute the remaining reads over the window.
    interval = 0.25
    for index in range(MAX_READS):
        fenced = poll and data.get("rc") and receipt_matches(data)
        try:
            answer = inspect_table(data)
        except Exception:  # noqa: BLE001 - a catalog read can fail in any backend
            answer = "verification unavailable"
        if answer == "pristine" and fenced:
            return "fenced pristine"
        remaining = stop - time.monotonic()
        if (
            not poll
            or answer not in ("pristine", "verification unavailable")
            or remaining < 0.25
            or data.get("prewrite")
            or (data["rc"] == 0 and data["contract"]["expected"] == digest([]))
            or index == MAX_READS - 1
        ):
            return answer
        interval = max(interval, remaining / (MAX_READS - index - 1)) if index >= 3 else interval
        time.sleep(min(interval, remaining))
    return UNAVAILABLE


if __name__ == "__main__":
    # A private full-duplex channel keeps catalog stdout out of the protocol.
    with socket.socket(fileno=0) as peer, peer.makefile("rb") as stream:
        for line in stream:
            data, first, poll, end = json.loads(line)
            answer = observe(data, poll, end)
            peer.sendall(json.dumps(answer).encode() + b"\n")
            if not first or answer != "pristine":
                break
