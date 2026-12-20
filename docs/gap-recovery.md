# Find and repair missing file partitions

Run `REMEDIATOR_ENV_FILE=/dev/null python -m examples.gap_recovery` from the repository
with the package dependencies installed. The example simulates scheduler and ledger
access. It reads synthetic files, computes totals in SQLite, publishes three missing
partitions, checks all 30 outputs and scans again.

## Registration and scan

Supply a complete business schedule. Omit holidays and off-hours. Each scheduled
`Slot` binds a job and partition to an aware close, an immutable output generation,
a source key in the same partition and a version. Daily labels are business dates
(`YYYY-MM-DD`). Hour labels are local starts with offsets (`2026-01-10T02:00+09:00`).
Include both offsets for a repeated hour. Use aware deadlines from your business
calendar. Grace is elapsed time after close. The inclusive range selects labels,
even when close falls on the next day.

```python
from datetime import date, datetime, timedelta, timezone
from remediator.gap_recovery import reconcile, impact

window = dict(start=date(2026, 1, 1), end=date(2026, 1, 30),
              timezone="Asia/Seoul", now=datetime.now(timezone.utc),
              grace=timedelta(minutes=15), limit=3)
preview = reconcile(slots, probe, **window)
results = reconcile(slots, probe, execute=True, **window)
plan = impact(spec, "sales", results)
```

See `examples/gap_recovery.py:batch` for construction. Use canonical absolute paths
in a trusted single-host directory. Reserve distinct paths per generation, including
markers. Version the input, transform and target together. `dependency_recovery.File.since`
and `Retry.deadline` use live epoch seconds. Injected `now` controls schedule evaluation
only. Use the current instant for live execution.

* For retained inputs, set `retained` to the committed file. Register a pure Python
  `Retry.transform` taking a dictionary of source bytes and returning nonempty bytes.
  Set `requires` and `causes` to `(source,)` and action to `recompute`.
* For recollection, omit `retained`. Use a read-only fetch of the exact pinned
  source bytes, empty dependencies and causes, and action `recollect`.
* Supply a trusted `probe(key) -> Receipt` backed by independent producer close
  records and an authoritative publication inventory. Bind key, source, version,
  supply, publication and expected SHA-256 hashes of both payloads. The expected
  output may come from an upstream manifest or independent calculation. Return
  `absent` only after definitive nonpublication and fencing all previous writers.
  File absence alone is insufficient. Report intermediate files as `staging`,
  multiple generations as `duplicate`, ambiguous writes as `uncertain`, and raise
  on lookup failure. Once published, the inventory must synchronously report
  `committed` with the same evidence. The example owns every writer in its directory.

## Results and limits

Unscheduled dates yield no rows. Each finding includes key, version, action, state,
reason and verified digest when available. A scan distinguishes waiting for close,
pending supply, explicit empty periods, changed input, unknown evidence, conflicts,
uncertain or partial commits, staging, duplicates, verified complete outputs and
confirmed gaps. Model individually repairable pieces as hourly partitions.
A mismatch inside an already published file requires review.

Execution is disabled by default. The limit counts attempted dispatches per call,
oldest close first, including refusals. Unregistered gaps are held. Additional
attempts are deferred. Automatic publication requires an existing auto-mode
retry decision for a failed Airflow batch attempt with a reviewed local output.
A missing run or successful attempt cannot grant this authority. Production needs
the existing ledger and scheduler adapters. No Spark or Iceberg job is required.

The standard claim serializes retries and survives restarts. The worker checks
policy again after transformation, rereads evidence and publishes exclusively.
It leaves interrupted claims and partial files for inspection. It never clears or
changes scheduler state. Only verified new commits yield `done`. Subsequent scans
report `complete`. Persist findings for downstream delivery. For a declared daily
root, `impact` uses corrected dates and the existing planner. Pair its steps with
the verified files and separately registered retries for `dependency_recovery.tick`.
Hourly outputs require a separately verified day rollup before daily planning.
This API provides no distributed lock, durable downstream queue or in-place repair.
