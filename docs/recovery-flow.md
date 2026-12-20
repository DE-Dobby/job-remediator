# Recovery from a closed calendar

Run `python -m remediator.recovery_example` after installation. The example collects
an immutable numeric export in Python, runs SQLite in memory, checks the sum with
Python, then inspects the same publications again. Its clock, export and permission
service are synthetic. No scheduler, Spark, Iceberg or database server is needed.

```python
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from remediator.recovery_example import example
from remediator.recovery_flow import recover

with TemporaryDirectory() as directory:
    args = example(Path(directory).resolve(), datetime.now(timezone.utc))
    preview = recover(**args)
    first = recover(**args, execute=True, limit=2, use_history=False)
    again = recover(**args, execute=True, limit=2)
    assert [r["state"] for r in first["work"]] == ["done", "done"]
    assert [r["state"] for r in again["work"]] == ["complete", "complete"]
```

## Operator contract

Build the schedule from the business calendar, independently of the scheduler run
list. Include old expected slots on each scan. Unlisted periods cannot be detected.
Use one trusted host and a private, persistent directory on a local filesystem.
Keep the same absolute, resolved SQLite journal across workers and restarts. Keep
its sidecar names free. Use a separate journal per environment. All publishers
must respect exclusive ownership. A caller with permission to forge a receipt,
change Python callbacks or replace files can defeat this boundary.

* Register one `Work(key, file, close, requires, route, transform, verify)` per
  (job, partition). Use a calendar date, month or whole ISO hour with UTC offset.
  Close is the actual business deadline including the date and timezone. Pass
  an aware clock callable and optional timedelta grace. The scan freezes its
  observation cutoff on entry and checks time again during execution. An
  injected clock never advances the PostgreSQL or scheduler clock.
* Assign each generation its own `dependency_recovery.File(path, version, since)`.
  Pin the version to a reviewed input snapshot and recipe. Use epoch seconds for
  the earliest acceptable producer commit. For sources use
  `dependency_recovery.publish(key, file, data, clock=now.timestamp)` with an
  aware datetime named now. The exclusive data file and adjacent .commit record
  bind key, version, timestamp and SHA-256. Keep previous generations intact.
  A business zero can use a nonempty encoding such as a CSV header. A definitive
  no-file zero is an empty receipt and cannot supply bytes to descendants.
* Supply the terminal observations from [failure tracing](failure_trace.md) with
  integer epoch seconds for at and seen_at, attempt and explicit version. The
  trace describes evidence **before** repair. A missing observation alone grants
  no permission. A conflict, ambiguous cause or unresolved prerequisite holds
  dispatch. A confirmed later delivery may resolve a local missing-source failure.
  Inspect trace.groups, trace.order and trace.stops alongside work, the actual
  topological sequence with state, gap, reason, cases and digest where applicable.
* Provide a read-only `probe(work) -> Check` from authoritative current inventory
  and policy. Return committed with the actual digest, empty with writer_closed,
  absent for confirmed nonpublication or uncertain otherwise. The adapter must
  reconcile all writers, including staging and duplicate destinations. For
  dispatch affirm authorized and writer_closed, clear paused and stopped, supply
  positive remaining budget, aware due and exclusive deadline, and one owner
  below. Include scheduler ownership, approval revocation, global stops, budgets,
  input version and output scope in each live check. Deny when any are unknown.
  A positive budget is a reserved allowance for this exact work. The per-call
  limit bounds attempts across routes, including failed attempts.
* Register trusted pure functions only. A transform takes a dictionary keyed
  by exact input keys and returns nonempty bytes. Its independent verifier
  takes that dictionary and output bytes and must return True. The verifier
  must also work on restart. Read-only previews may call probes and verifiers.
  No observations, log strings or JSON fields are interpreted as commands.

| Route | Required ownership and additional evidence |
|---|---|
| input | Inspect a retained commit only. |
| backfill | never_started, an independent scheduler attestation of no attempt, failure, decision, retry owner or live writer. Pin a read-only source before granting this separate permission. |
| derive | never_started or blocked with an observed upstream_failed attempt and a traced cause. All dependencies must have verified bytes. |
| retry | ledger with failed attempt and matching diagnostic code. Register a dependency_recovery.Retry in Work.retry instead of Work.transform. |
| history | local_failure for independently governed local jobs only, or ledger with Work.retry for every managed failure. Both require a matching failed attempt and the current Incident in Work and Check. |

A managed failure always requires the original ledger, configured scheduler,
reviewed path and automatic retry decision. The live path checks the original
dispatch policy, governor, due time, as-is budget and exclusive rerun claim.
Preview holds these jobs because live checks can trip a global stop. The flow
never clears Airflow. Do not run a separate retry worker or use standalone
recovery APIs for the same local ownership. For local-only jobs the probe is
the policy authority. It must exclude any ledger-owned failure.

## Corrections and history

Pass `correction=Correction(spec, source, tuple(changed), hours)` to restrict
the run to the union of changed slots, their descendants and required inputs.
Use the [reprocessing plan](reprocessing-plan.md) declaration with available
dates through the actual cutoff. For daily corrections omit hours. For hourly
corrections provide a map from each affected calendar date to **all scheduled**
offset hours on that date, including unchanged hours. Use midnight day boundaries.
The calendar is authoritative, including sparse schedules and daylight saving.
Register the hours and daily rollup under the same source job. Register fresh
derive targets for affected daily, rolling and monthly outputs. Use input for
unaffected retained prerequisites. `impact(spec, source, changed, hours)` returns
the required key tuples in advance. An incomplete range fails closed.

For history pass an operator-maintained casebook Path as book. Follow
[history recovery](history-recovery.md) for scope, reviewed confirmations and
daily input references. One earlier distinct, reviewed, applied and confirmed
same-input resolution is required. A contrary or unconfirmed matching case
holds the action. For source_missing use wait_for_delivery with one matching
producer input and the delivery signal including sha256 in Check.signal. For
http_rate_limited use wait_for_service, a pinned read-only collection with no
parents, comparable positive Check.input_size and Check.due set to the later
of Retry-After and policy eligibility. Hold if that time is unavailable.
No HTTP endpoint or executable is taken from history. Setting use_history=False
disables just this route. Automatic outcomes stay in the journal.

A crash after a claim or an unconfirmed publication leaves an unresolved row.
Inspect the original attempt, journal and inventory manually. Never delete the
claim to retry. There is no distributed transaction or automatic takeover.
Verified completed generations are read again on restart. Reuse the same input
snapshot, dependency declaration and verifier for each generation.

## Read-only CLI

Run `python -m remediator.recovery_flow inventory.json` with a trusted local
manifest. It accepts no execution switch. Each schedule item is inventory-only.
A derived file requiring a business verifier needs the Python API for release.

```json
{
  "as_of": "2026-01-03T00:00:00+00:00",
  "journal": "/var/lib/batch/claims.db",
  "observations": [],
  "schedule": [{
    "job": "export", "partition": "2026-01-01", "version": "v1",
    "path": "/var/lib/batch/export-v1", "since": 1767225600,
    "close": "2026-01-02T00:00:00+00:00", "publication": "absent"
  }]
}
```
