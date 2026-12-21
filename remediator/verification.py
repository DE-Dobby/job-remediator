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

import psycopg2.errors

from remediator import atomic_batch, config, declared, ledger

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
        # A declaration without a version binds the input through the expected output alone
        or (spec["version"] is not None and summary.get("jr-input") != spec["version"])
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


def for_run(outputs, proof):
    """The declared outputs as they read for this proof's run: a `verify:` declaration names
    its table with placeholders, and each run's proof holds what they were filled with."""
    template = (proof or {}).get("template")
    target = template and proof["contract"].get("target")
    if not target or outputs is None:
        return outputs
    return [dict(o, identifier=target) if o["identifier"] == template else o for o in outputs]


def matches(outputs, proof):
    outputs = for_run(outputs, proof)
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


def declared_verification(run) -> bool:
    """True when this task's declaration has `verify:`, so every run is verified."""
    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        return any(o.get("verify") for o in ledger.job_outputs(conn, ids.job_id, ledger.now(conn)))


def prepare(run, contract, deploy_mode, reader, variables=None):
    """Admit one verified submission: reserve the attempt, resolve the contract (from the
    declaration when `contract` is None) and require the target to be untouched.

    Raises:
        declared.Held: the reason the submission may not be made. It is stored with the
            attempt, so the judgment of the failure says it too.
    """
    from dataclasses import replace

    with closing(ledger.connect()) as conn:
        ids = ledger.ensure_run(conn, run)
        outputs = ledger.job_outputs(conn, ids.job_id, ledger.now(conn))
        previous = None
        if run.attempt > 1:
            previous = ledger.verification_for(conn, ids, replace(run, attempt=run.attempt - 1))
        # An attempt whose preflight failed never started spark-submit and wrote nothing
        unstarted = run.attempt == 1 or bool(previous and previous.get("never_started"))
        proof = {
            "request": uuid.uuid4().hex,
            "outputs": outputs,
            "result": "unverified",
            "contract": {},
        }
        if unstarted:
            proof["never_started"] = True
        save(conn, ids, run, proof, reserve=True)
        try:
            template = None
            declaring = [o for o in outputs if o.get("verify")]
            if declaring:
                if contract is not None:
                    raise declared.Held("this task's declaration has `verify:`: remove the "
                                        "verification= argument from the call")
                if len(outputs) != 1:
                    raise declared.Held(f"a `verify:` task declares exactly one output, not "
                                        f"{len(outputs)}")
                template = declaring[0]["identifier"]
                contract = declared.build(run, declaring[0]["verify"], template, variables or {})
                outputs = for_run(outputs, {"template": template, "contract": contract})
            admitted = dict(proof, outputs=outputs)
            if template:
                admitted["template"] = template
                if unstarted:                  # one run per table; its retries keep it
                    admitted["reserves"] = contract["target"]
            _admit(run, contract, deploy_mode, admitted, outputs)
            if not unstarted:
                if (
                    not execution_checked(conn, ids, run)
                    or not previous
                    or previous["contract"] != contract
                    or previous["outputs"] != outputs
                ):
                    raise declared.Held(
                        "retry not checked or contract changed: the expected output, input "
                        "version, table or declaration differs from the previous attempt, or "
                        "the retry did not pass the pre-execute check (the cluster policy in "
                        "act mode, or pre_execute=before_retry)")
                # The preflight below rechecks the same table after the receipt.
                if atomic_batch.is_atomic(admitted):
                    if not atomic_batch.retryable(previous):
                        raise declared.Held("batch no longer pending")
                elif previous.get("authority"):
                    if not receipt_matches(previous):
                        raise declared.Held("final receipt unavailable")
                elif previous.get("prewrite") not in ("no_write_query", "write_stage_not_started"):
                    raise declared.Held(
                        "missing pre-write proof: nothing shows the previous attempt stopped "
                        "before its write (REMEDIATOR_HISTORY_URL and Spark event logs)")
            if atomic_batch.is_atomic(admitted):
                if atomic_batch.read(admitted) not in ("pristine", "equivalent batch"):
                    raise declared.Held("conflicting business key")
            else:
                seen = reader.read(admitted, preflight=True)
                if seen != "pristine":
                    raise declared.Held(_not_pristine(contract["target"], seen))
            admitted.pop("never_started", None)
            try:
                save(conn, ids, run, admitted)
            except psycopg2.errors.UniqueViolation:
                conn.rollback()
                raise declared.Held(
                    f"another run already uses the table {contract['target']}: give each "
                    "input its own table (put {ds_nodash} or {run_id} in the name)") from None
        except declared.Held as exc:
            proof["result"] = str(exc)
            save(conn, ids, run, proof)
            raise
        return admitted


def _not_pristine(target: str, seen: str) -> str:
    if seen in (UNAVAILABLE, "verification unavailable"):
        return (f"the table {target} cannot be read within the time limit of the "
                "verification (`seconds`): it must exist, the catalog settings "
                "(PYICEBERG_CATALOG__*) must be set where the task runs, and a busy worker "
                "may need a longer limit")
    return (f"the table {target} is not new and empty ({seen}): each input needs its own "
            "table (put {ds_nodash} or {run_id} in the name)")


def _admit(run, contract, deploy_mode, proof, outputs) -> None:
    """The conditions on the submission itself, each with its own reason."""
    atomic = contract.get("target") == atomic_batch.TARGET
    identity = "business_key" if atomic else "table_uuid"
    keys = {"run_key", "version", "target", identity, "expected", "seconds",
            "exclusive_final_append"}

    def require(ok, why):
        if not ok:
            raise declared.Held(why)

    require(deploy_mode == "client", "verification needs client deploy mode")
    require(not config.commit_check_command("iceberg"),
            "REMEDIATOR_COMMIT_CHECK_ICEBERG is set: verification uses the built-in check, "
            "unset it")
    require(run.attempt >= 1 and run.job_kind == "batch" and run.job_type == "spark"
            and not run.generation, "only one batch Spark submission per task can be verified")
    require(set(contract) == keys,
            f"the verification contract needs exactly the keys {', '.join(sorted(keys))}")
    require(contract["run_key"] == run.run_key,
            "verification.run_key must be this run's id (context['run_id'])")
    require(contract["exclusive_final_append"] is True,
            "verification.exclusive_final_append must be True")
    require(type(contract["seconds"]) is int and 2 <= contract["seconds"] <= 120,
            "verification.seconds must be a whole number from 2 to 120")
    text = ["target", identity, "expected"]
    if "template" not in proof or contract["version"] is not None:
        text.append("version")
    for k in text:
        require(isinstance(contract[k], str) and contract[k].strip(),
                f"verification.{k} is empty")
    require(re.fullmatch("[0-9a-f]{64}", contract["expected"]),
            "verification.expected must be remediator.verification.digest(rows)")
    require(atomic or len(contract["target"].split(".")) >= 3,
            "verification.target must be catalog.namespace.table")
    require(not (atomic and contract["expected"] == digest([])),
            "an empty batch cannot be verified")
    active_budget(contract["seconds"])
    proof["contract"] = dict(contract)
    require(len(outputs or []) == 1,
            f"this task needs exactly one declared output, found {len(outputs or [])}: load "
            "it with `remediator declare-outputs`, then `remediator doctor --task`")
    require(outputs[0]["identifier"] == contract["target"],
            f"the contract's target {contract['target']} is not the declared output "
            f"{outputs[0]['identifier']}")
    scope = atomic_batch.SCOPE if atomic else SCOPE
    wrong = [f"{k}: {v!r}" for k, v in scope.items() if outputs[0].get(k) != v]
    require(not wrong, f"the declared output must say {', '.join(wrong)}")
    require(matches(outputs, proof), "output declaration changed")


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
                marker = f"JR_EMPTY {proof['request']} {proof['contract']['version'] or '-'}"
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
