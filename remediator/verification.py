"""One exclusive, initially pristine Iceberg table per immutable input."""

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

from remediator import config, ledger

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


def inspect_table(proof):
    from remediator.iceberg_check import _load_catalog

    spec = proof["contract"]
    catalog, *name = spec["target"].split(".")
    table = _load_catalog(catalog).load_table(tuple(name))
    meta = table.metadata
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
MAX_READS = 60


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
        deadline = time.monotonic() + proof["contract"]["seconds"]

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
        and SCOPE.items() <= outputs[0].items()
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
                "table_uuid",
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
                for k in ("version", "target", "table_uuid", "expected")
            )
            or not re.fullmatch("[0-9a-f]{64}", contract["expected"])
            or len(contract["target"].split(".")) < 3
        ):
            raise ValueError("invalid verification contract")
        proof["contract"] = dict(contract)
        if not matches(outputs, proof):
            raise ValueError("one reviewed exclusive Iceberg append required")
        if run.attempt > 1:
            prev = ledger.verification_for(conn, ids, replace(run, attempt=run.attempt - 1))
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT FROM attempt a JOIN failures f USING (attempt_id)
                               JOIN decision d USING (failure_id) JOIN dispatch_audit x ON x.decision_id=d.decision_id
                               WHERE a.job_run_id=%s AND a.generation=0 AND a.try_number=%s
                               AND x.via='before_execute' AND x.allowed""",
                    (ids.job_run_id, run.attempt - 1),
                )
                if (
                    cur.fetchone() is None
                    or not prev
                    or prev["contract"] != contract
                    or prev["outputs"] != outputs
                ):
                    raise ValueError("retry not checked or contract changed")
            # The preflight below rechecks the same table after the receipt.
            if prev.get("authority"):
                if not receipt_matches(prev):
                    raise ValueError("final receipt unavailable")
            elif prev.get("prewrite") not in ("no_write_query", "write_stage_not_started"):
                raise ValueError("missing pre-write proof")
        if reader.read(proof, preflight=True) != "pristine":
            raise ValueError("target not pristine or unavailable")
        save(conn, ids, run, proof)
        return proof


def finish(run, proof, app, rc, emit, lines, history, reader):
    proof.update(app=app, rc=rc)
    writes = (history or {}).get("write_evidence") or {}
    if (
        rc
        and app
        and writes.get("state") == "none"
        and writes.get("code") in ("no_write_query", "write_stage_not_started")
    ):
        proof["prewrite"] = writes["code"]
    result = reader.read(proof, wait=True) if rc is not None else UNAVAILABLE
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
    interval = max(0.25, (stop - time.monotonic()) / (MAX_READS - 1))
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
