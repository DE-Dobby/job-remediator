"""Run with python -m examples.history_recovery from the checkout."""
import hashlib
import json
import tempfile
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from remediator import casebook
from remediator.history_recovery import Incident, Permit, Registration, Scope, recover

SCOPE = Scope("totals", "lab", "daily", "numbers-v1", "code1", "sum", "export", "rules1")
NOW = datetime(2026, 1, 2, 10, tzinfo=timezone.utc)


def total(data):
    return str(sum(map(int, data.split()))).encode()


def verify(data, output):
    # Independent check for this small example's two-row contract.
    rows = data.splitlines()
    return len(rows) == 2 and int(rows[0]) + int(rows[1]) == int(output)


def local_policy(item):
    return Permit(item, approved=item.scope == SCOPE, paused=False, stopped=False,
                  safe_to_retry=True, retries_left=1, due_at=item.failed_at)


def registration(root, now=NOW):
    day = now.date().isoformat()
    item = Incident(SCOPE, day, "v2", "source_missing", "empty",
                    now - timedelta(minutes=2), now + timedelta(minutes=10))
    source = root / f"{day}.in"
    source.write_bytes(f"{now.day}\n4\n".encode())
    signal = dict(job=SCOPE.job, env=SCOPE.env, target=SCOPE.target, schema=SCOPE.schema,
                  input_ref=item.input_ref, producer=SCOPE.producer, observed_at=now.isoformat(),
                  deadline=item.deadline.isoformat(), run="succeeded", complete=True,
                  sha256=hashlib.sha256(source.read_bytes()).hexdigest())
    source.with_suffix(".in.commit").write_text(json.dumps(signal))
    return Registration(item, source, root / f"{day}.out", total, verify, local_policy)


def reviewed_example(root, book):
    yesterday = NOW - timedelta(days=1)
    reg = registration(root, yesterday)
    item = reg.incident
    source = reg.source.read_bytes()
    ids = dict(case_id="first", input_ref=item.input_ref)
    casebook._append(book, dict(type="case", **ids, **asdict(item.scope),
                                error_code=item.error_code, write_state=item.write_state,
                                input_size=len(source), occurred_at=item.failed_at.isoformat(),
                                action="wait_for_delivery"))
    # Simulate the operator's reviewed retry, then read back the same day's publication.
    with reg.output.open("xb") as stream:
        stream.write(reg.transform(source))
    if reg.verify(source, reg.output.read_bytes()) and source == reg.source.read_bytes():
        casebook._append(book, dict(type="confirm", **ids, reviewed=True, applied=True,
                                    same_input_result="resolved", confirmed_at=yesterday.isoformat()))


def demo(root):
    book, journal = root / "cases.jsonl", root / "runs.db"
    book.touch()
    reg = registration(root)

    def run(entry):
        return recover(book, journal, entry.incident, entry, enabled=True, clock=lambda: NOW)

    baseline = run(reg)
    assert baseline.state == "held" and not reg.output.exists()
    reviewed_example(root, book)
    assert not casebook.load(book)[1]
    changed = replace(reg.incident, scope=replace(SCOPE, job_version="code2"))
    different = run(replace(reg, incident=changed,
                            policy=lambda item: replace(local_policy(item), approved=True)))
    assert different.state == "held" and not reg.output.exists()
    repeated = run(reg)
    assert repeated.state == "done" and reg.output.read_bytes() == b"6"
    return {"without_history": baseline, "changed_code": different, "with_history": repeated}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        for label, outcome in demo(Path(directory).resolve()).items():
            print(label, outcome)
