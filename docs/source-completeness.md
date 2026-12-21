# Verify a closed source before publication

Run `python -m remediator.source_example` after installing the wheel. It creates
a temporary SQLite producer, drops one order in transit, retries the full
delivery and repeats it. Both publication paths use local SQL and CSV.
The first call prints the business day, `partial_loss 1 False False`.
Both later calls print `matched 0 True True`.

## Producer contract

Use a trusted scheduler's final business-day cut. Each (job, day) is a full
replacement stream. The input version identifies one immutable close, including
its cutoff, and the positive generation orders closes within that stream.
Use a new version and larger generation for any correction, deletion, new cutoff
or changed snapshot transformation. Daily stores have one fixed code revision.
For an entire rolling snapshot use its partition as the day. A missing key
then refers to that snapshot date. To diagnose original order dates, partition
the producer query and deliveries by order date and submit each due date,
including historical corrections.

```python
from remediator import source

scope = source.Scope(job, business_day, close_id, code_revision, generation)
# Producer transaction, before transmission, independent of the consumer
evidence = source.capture(
    scope,
    producer.execute("SELECT id, amount FROM orders WHERE day=?", (business_day,)),
    closed=close_is_final, complete=query_finished_successfully,
)
```

Use a consistent producer transaction or authoritative independent ledger.
Send the evidence separately and supply the expected scope from the schedule.
The flags must come from trusted close and read status. For a failed producer
read send `None` or incomplete evidence. Never call capture on the received
payload. The library cannot authenticate the producer, detect a shared upstream
omission, discover a newer unannounced close, or infer a completely unreported
delivery. Poll the close inventory on every run. Submit an empty iterable for
a known empty delivery and set `observed=False` for an uncertain consumer read.
Supply unique nonblank text keys and exact string or integer values, preserving
duplicates until comparison. Encode richer values consistently upstream.
Evidence and comparison use memory proportional to the partition.

**Known limit:** if the same row is missing from the source database and from the
comparison records, nothing here can notice. Both sides agree, so the check passes.
It finds rows lost between two records, not rows that were never recorded.

`source.compare(scope, received, evidence, observed=True)` is a standalone
diagnostic. Its Check is never an authorization token. Check `ok` for
`matched` or confirmed `empty`. Inspect `scope.day`, `missing`, `extra`,
`changed`, `duplicates` and `reason` for partial or total loss, key substitution,
unexpected rows, duplicate keys or changed values. Up to five missing keys
appear as 16 hex characters each from `source.fingerprint(key)`.
Treat deterministic hashes as sensitive, especially for guessable IDs.
Missing counts are unknown (`None`) for absent, open, incomplete, invalid,
wrong-scope or stale evidence and incomplete observations. Without independent
evidence, legitimate deletion and loss can look identical.

## Full snapshots in a scheduler

```python
from remediator import multi_sink

def project(rows):
    return {
        "detail": {k: str(v) for k, v in rows},
        "csv": {"total": str(sum(v for _, v in rows))},
    }

result = multi_sink.reconcile_source(
    ledger, scope, received, evidence, {"detail": sql_sink, "csv": csv_sink},
    transform=project, apply=True, fenced=still_owner,
    authorize=allow_snapshot, budget=2,
)
if not result.complete or result.outstanding:
    schedule_retry(result.source_check, result.outstanding, result.states)
```

The optional pure transformation receives the sorted immutable verified pairs
inside the ledger transaction. Return a mapping of string keys to string values
for every sink. Avoid I/O, reentry and external data. The caller owns the
transformation's correctness. Omitting it copies values as text. The library
derives the batch and targets, binds the source digest to the manifest, checks
the current generation before each write and re-reads consumer state.
`complete` covers this partition. `outstanding` lists unresolved source checks
for this job in this ledger across partitions. Track sink retries separately.
A blocked delivery creates no batch receipt. Apply records the source status
even with zero sink budget. Read-only calls require prior accepted evidence
and a storage receipt for success and never record a new failure.
Once enrolled, the stream rejects plain `reconcile` on that ledger.

## Daily detail, totals and windows

```python
from remediator import catchup, daily

day = catchup.Source(scope.day, arrival_day, scope.generation,
                     scope.input_version, tuple(sorted(received)))
progress = daily.run(
    store, publication_ledger, sinks, as_of=today,
    deliveries=[daily.Delivery(day, evidence, observed=read_finished)],
    approved_store=approved_id, approve_sql=review_plan,
    authorize=allow_snapshot, fenced=still_owner, budget=20,
)
if not progress.complete:
    schedule_daily_retry(progress.attempts, progress.checks, progress.sql.blocked)
# Restart or inspect without making changes
progress = daily.run(store, publication_ledger, sinks)
```

Use [daily provisioning and approvals](daily.md) and a dedicated store.
Daily amounts are signed SQLite integers. Arrival metadata belongs to transport
and must remain stable on replay of a registered generation. The first approved
`deliveries` call (even an empty list) enables verification for the whole store.
Resubmit any legacy days with independent evidence. Legacy `inputs` and direct
registration are then disabled. `attempts` describes this call and `checks`
retains the latest decision per submitted date. An unresolved replacement holds
the collection and publication watermarks and dependent rolling and monthly
outputs. Older stored rows and receipts remain historical and visible.
Use the progress watermarks to decide what is current. Unaffected outputs
can still advance.

## Operating boundaries

Keep the same local stores and ledgers across runs. Use cooperating writers
and a live exclusive fence. Approval callbacks and budgets retain their existing
roles. A false source fence raises PermissionError on apply. Bad arguments,
invalid calendars, conflicting manifests, concurrent supersession and adapter
errors can require inspection or retry. Do not acknowledge exceptions.
Retry transient loss with the identical close and original evidence. An older
delivery cannot clear a newer failure. A different authoritative payload needs
a fresh generation and version. A final empty replacement can delete all keys.
A successful retry checks previously committed destinations before writing.
Existing unprotected `multi_sink.reconcile` and `daily.run(inputs=...)` remain
available for storage checks with caller-supplied data. Their success alone
offers no independent assurance about source completeness.
