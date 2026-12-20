# Daily catch-up for a local SQLite consumer

Run `python -m examples.catchup` from the checkout. Python 3.10+ and the standard
library suffice. No scheduler or background process is installed.

## Operating contract

Provision once with `c.initialize(path, job, revision, start)` after importing
`from remediator import catchup as c`. Use a new absolute resolved Path in a
trusted local directory. One database owns one job and one code/rule revision.
Record the operator-approved store ID from initial provisioning separately.
Use a fresh database and replay inputs for a new revision. The schema is fixed.
The caller controls filesystem access, producer authorization, trusted manifest
distribution and the repair permit. A store ID pins the chosen target and is
not a secret or an authentication mechanism.

On each batch invocation, refresh the inventory from the producer, including
historical corrections. Retry unacknowledged deliveries. Use ISO calendar dates
in the caller's business timezone. For example, given a verified delivery and
an independently configured permit, run the following.

```python
from remediator import catchup as c

c.advance(path, as_of, states=exceptions)
for snapshot, trusted_digest in deliveries:
    c.register(path, snapshot, verified_digest=trusted_digest)
reviewed = c.plan(path)
result = c.repair(path, reviewed, approved_store=permit)
complete = result.verified_through == result.as_of
```

* `advance` durably extends the calendar. Unspecified new days are missing.
  Supply a mapping of exceptions. Use `off` for unscheduled dates, `pending`
  for unconfirmed inputs, `missing` for absent inputs and `error` for rejected
  evidence. States persist. Do not replay an obsolete exception over a ready day.
  To withdraw confidence in a previously accepted input, set pending or error.
  A higher verified generation is then required. A duplicate cannot release a hold.
* `Source(day, arrived, generation, input_version, rows, row_arrivals=())`
  represents the complete replacement for a business day. Use a positive increasing
  integer generation, a new immutable version per day, and sorted unique
  `((key, amount), ...)` tuples of text and signed 64-bit integers. Totals must
  also fit SQLite integers. Empty tuples explicitly prove zero rows. Optional
  per-row arrival dates follow key order and cannot exceed the snapshot arrival,
  which cannot exceed as_of. Only day determines attribution. A trusted upstream
  verifier computes `source.digest(job, revision)` on the independent reference
  after confirming completeness and scope. Never derive approval from untrusted
  payloads alone. A digest checks equality and cannot authenticate a producer.
  Repeating the current generation is harmless. Stale or conflicting inputs fail.
* Provisioning, scheduling and registration are explicit writes. `plan`, `read`
  and `repair` without a permit only inspect. Serialize inventory refreshes with
  your batch scheduler. Each call commits separately. A crash during ingestion
  requires replay from the last acknowledged delivery. Only registered generations
  are visible to the local transaction.
* `Plan.latest` retains the latest evidence even for withdrawn dates. `days`
  lists supply states, with `corrected` for generation above one. See
  `latest` for the row count. `changes` lists derivable consumer mismatches
  (missing, changed version or error), with exact previous and expected outputs.
  `blocked` lists unavailable calculations. Previously published blocked values
  can remain visible. Gate consumption on current verification.
* `collected_through` and `verified_through` are contiguous prefixes.
  Verification includes monthly output on the last calendar day evaluated in
  each month. A past mismatch can move either checkpoint backwards. Today's
  independent outputs may still be repaired. Each invocation reconstructs
  progress from durable inventory and fresh consumer reads. There is no separate
  success flag to lose after a commit.

## Calculation and publication

The start date is the beginning of history. Include prior history if an initial
month or trailing window needs it. Each scheduled day has detail, daily sum
and a rolling sum for that day and the preceding six calendar dates. Off days
contribute nothing. Each month with scheduled days has a first-of-month key
and an inclusive `through` cutoff. Aggregate rows use the key `total`.
Rolling and monthly versions fingerprint the ordered source dates and versions
plus cutoff. The planner scans retained history and checks every consumer on
each invocation. It reuses totals matching stored calculation fingerprints,
recomputes affected sums once per plan, and replaces only mismatches. Budget
memory and transaction time for local, bounded history and complete rows.

SQL consumers read `publication(kind, partition, version, through)` and
`result(kind, partition, item, amount)` in one snapshot, using the identity
table for job and revision. An empty publication has metadata and no rows.
`c.read(path, output)` returns the observed Output or None. Repair locks the
writer, checks schema, store, mutation epoch, source digests, prior rows and
versions against the reviewed plan, and atomically replaces partitions.
Replan on conflict. An optional observer receives `after_partition` per
replacement, then `before_commit` and `after_commit` before a fresh read-only
plan. Exceptions propagate. Rerun planning after any ambiguous outcome.

Use scheduled dates from gap_recovery slots and complete snapshots checked by
integrity.review. For a nonempty `reviewed.changed_days`, pass that list to
`recovery_flow.impact(spec, source, reviewed.changed_days)` or
`reprocessing_plan.plan(spec, source, reviewed.changed_days, "corrected")`.
Use changes directly for aggregate-only repairs.

For each external target call
`c.publish(result.expected, verify=read_back, write=conditional_publish)`.
The default omits writes. The verifier must independently read actual keys,
values, version, cutoff and scope into an Output or return None for confirmed
absence. Raise on uncertainty. The writer must enforce its own authorization
and conditional generation check. Use Output.scope for stable identity, including
kind. A callback exception propagates. Require zero unresolved outputs, no
blocked work and a still-current verified SQL plan before reporting joint
success. There is no cross-store atomicity.
