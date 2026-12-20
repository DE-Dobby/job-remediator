# Publish a daily batch with corrections

Use `remediator.daily_close.recover_day` when a scheduler can deliver a new date
and a correction to an earlier date together. A scheduled call sees the whole
set before calculating totals. Separate calls cannot anticipate a later
delivery. Run `python -m remediator.daily_close_example` for an offline example
with a missing order, a corrected date, SQL, CSV and an idempotent replay.

```python
from remediator.daily_close import recover_day

report = recover_day(
    ledger, sinks, store=store, as_of=business_date,
    latest=provider.current_manifest, load=provider.load, supply=archive.supply,
    arrived=arrival_by_date, mode="witness",
    apply=True, approved_store=pinned_store_id, policy=may_process,
    fenced=still_owner, approve_sql=may_repair, authorize=may_publish,
)
```

## Scheduling and evidence

- Initialize the dedicated local store once with `catchup.initialize`. Keep
  its approved identity separately. Persist the store, adjacent `.recovery`
  database, separate publication ledger and target identities across runs.
- `latest()` must return an ordered, nonempty sequence of current
  `source.Scope` objects for **all** new and changed dates, one per date.
  Include unresolved replacements again. Provide the same arrival date on
  replay. Every scope must match the store job and revision and be within
  the calendar through `as_of`. Use integer amounts and complete replacements.
  Missing dates block dependent results. Explicitly close a legitimate empty
  date. The application must discover new dates and unseen corrections.
- Supply [recollection callbacks](recollection.md). The default `intake`
  compares receipt, database and delivery. The optional [witness
  mode](intake-witness.md) checks an independent sender record as well.
  The explicit `producer` mode covers transport only. Revalidate older
  dates after raising the evidence level. A lost event absent from every
  trusted record cannot be detected.
- Use a live writer fence that excludes head changes as well as competing
  writers at commit time. The manifest is checked repeatedly. On a head
  change, retry with a fresh manifest. Inspection is the default. It requires
  a registered cut at the same horizon and never requests a replacement.

## Recovery and publication

The scheduler reserves the whole set, invalidates affected dates and
checks the deliveries before repairing SQL. An incomplete date blocks its
detail, daily total and every rolling or monthly total that depends on it.
The approved SQL store can retain verified, independent results while a
sibling date is blocked. A failed source check stops that call before
external publication. Previously visible versions may remain.

The source policy covers ingestion and transformation. A staged date that
has yet to reach SQL requires current permission even on a later run.
SQL repair requires separate approval of the exact plan, including a
second check at commit. After reading back the verified detail and daily
total, the source reservation can end. A failed external write resumes
from the approved SQL outputs with fresh destination authorization at
each commit. Restrict publication with `authorize(name, snapshot)` even
when the source has already been accepted. Authenticate all reads separately.

A matching durable receipt skips the write pass for an existing version.
Every close still reads each consumer's live output. A missing or changed
previously verified target blocks completion. Independent destinations can
be temporarily out of sync. Gate downstream use on `report.complete`.
`report.outstanding` tracks source work. Check `report.result` for publication
progress when available. A failure can occur before a result is returned.
Retry the same schedule after temporary failures and inspect persistent
denials or generation conflicts.

All dates share one [callback budget](recollection.md#state-limits-and-restart).
A manifest read counts once, and a permission check counts per scope.
Internal SQL queries and inventory bookkeeping are outside those counts.
Final verification grows with calendar length and destination count.
The default limit can still be exhausted on longer histories.
