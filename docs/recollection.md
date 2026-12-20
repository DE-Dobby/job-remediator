# Scheduled recovery for closed daily replacements

Run `python -m remediator.recollection_example` in the installed package. It creates
a disposable independent SQLite intake before loading the producer, drops one
order during loading and another during transport, then uses a separate archive.
It never edits the producer. A successful recovery proves the consumer copy.
The source database can still be missing the first order.

## Connect a scheduled batch

Use one call per job and business date. Schedule unresolved dates again, including
past corrections. The scheduler must provide a trusted current head for each
date and revisit dates whose heads can change. This library runs no daemon.
Both paths default to inspection. Here is the shape of an applying call with
application-supplied providers, destinations and live approvals.

```python
from remediator.recollection import Limits, recover

report = recover(
    ledger, sinks, latest=provider.latest, load=provider.load,
    supply=provider.supply, transform=project, apply=True,
    policy=may_recover, fenced=still_owner, authorize=can_publish,
    limits=Limits(reads=1000, writes=12, transforms=2,
                  retries=4, interval=0.1, seconds=30),
)
```

* `latest()` returns `source.Scope(job, day, input_version, revision, generation)`.
  Use an ISO date, an immutable version identifying the final cut, a code revision
  and a positive increasing generation. Change version and generation for every
  replacement, including a deletion or an explicitly closed empty day. For a
  changed daily code revision provision a matching store. Never infer the head
  from a delayed delivery.
* `load(scope)` returns `View(receipt, producer, Shipment(scope, rows, observed=True))`.
  Each evidence object comes from `source.capture(scope, rows, closed=True,
  complete=True)` on its own consistent snapshot. Close the intake independently
  before loading the producer. Materialize cancellations and corrections into
  that final replacement upstream. Keep keys unique and nonempty and use string
  or integer values. A failed read must raise or set observed false. An empty
  observed tuple means the reader finished and saw no rows.
* `source.audit(scope, receipt, producer, rows)` compares intake to storage,
  storage to delivery and intake to delivery. Inspect `origin`, `transit` and
  `end_to_end` separately. Only pure omissions qualify for resupply. Open,
  incomplete, missing, inconsistent or out-of-scope evidence, duplicates,
  substitutions and changed values hold publication. Seals check consistency.
  The application must authenticate the sources. Correlated omissions in all
  trusted records can escape detection.
* The default `mode="intake"` requires both records. To recover transport loss
  with only producer evidence, pass `mode="producer", load=provider.load_producer`
  and return `View(None, producer, delivery)`. Only transit is verified. Origin
  and end-to-end report `intake_unchecked`. An applying intake reservation pins
  the stronger policy for the job. Recheck earlier producer-only or legacy
  dates under intake before declaring the job complete. Daily aggregates that
  depend on these dates wait. An already published inconsistent cut needs a
  fresh version and generation.
* Bind only an authorized, repeatable reader as `supply(scope, keys)`. It gets
  sorted full `source.fingerprint(key)` strings for every missing key and must
  return exactly those rows as a scoped Shipment. If only a same-cut full
  snapshot is available, explicitly select `full=True` to receive None for keys.
  Return None while awaiting supply. Recovery checks all keys, multiplicities
  and typed values again. No rows are derived from digests. No automatic
  fallback uses weaker evidence. `recollection_local.Local` reads JSON head and
  shipment files and three separate SQLite files in read-only mode. See
  `recollection_example.fixture` for their schemas.
* `transform(sorted_rows)` is a deterministic pure function returning a mapping
  from every destination name to a string-keyed mapping of strings. The default
  stringifies each value. Keep destination identities stable and change the
  code revision for a changed transformation. The snapshot path uses
  `multi_sink.reconcile_source`. The example uses a distinct detail table,
  total CSV and FTS5 index. Each sink implements `multi_sink.Sink`. A read
  returns the current Snapshot or None for confirmed absence and raises on
  uncertainty. A publish must compare against the previous snapshot under
  exclusion, invoke its guard just before committing, and roll back on failure.
* For the daily path omit transform and pass `store=store, approved_store=store_id,
  approve_sql=approve_plan, as_of=end, arrived=arrival`. Provision once with
  `catchup.initialize`, retain the approved store identity independently, and
  use a dedicated publication ledger. Supply integer amounts, a stable arrival
  date (default business day) and a calendar covering it. The calendar can
  advance through as_of. The same implementation as `daily.run` computes detail,
  daily, rolling seven-day and monthly outputs. An unresolved replacement
  invalidates the day's eligibility before fetching. Existing physical outputs
  may remain visible. Consumers should gate use on verified progress.
* `policy(scope)` grants inventory, journal, transformation and archive access.
  `fenced()` confirms live exclusion. `authorize(name, snapshot)` grants only the
  proposed destination write. `approve_sql(plan)` approves the exact local SQL
  repair and is checked again before commit. Return literal True. Denials cause
  bounded polling, fence loss stops the pass. The application must enforce
  permissions and fencing atomically at the storage boundary and authorize
  read access independently, including inspection.

Use [daily close](daily-close.md) for multiple corrections in one scheduled
run. Select [witness mode](intake-witness.md) when the sender has a separate
record of events before intake.

## State, limits and restart

Keep the ledger, daily store and adjacent `.recovery` database together in
dedicated, private local storage. The sidecar is next to the ledger for
snapshots and the store for daily runs. It contains reservations, evidence
seals, pending scopes and possibly sensitive cached projection values. Keep
one stable set of paths and one cooperating writer protocol. Do not mix
legacy writers into upgraded stores. Existing source checks are consulted on
upgrade. POSIX directory locking serializes cooperating processes. The head is
reread inside the lock, around publication and on generation changes. Producers
must make head changes and sink commits mutually exclusive through the live
fence. This is not a distributed transaction. A process can exit between
commits. A later invocation verifies actual contents and resumes unfinished
writes. A crash before projection cache commit can repeat a pure transform.

Limits apply across retries and generations in one call. Reads count provider,
approval, fence and consumer read callbacks. Writes count guarded publication
attempts and daily SQL repair attempts. Transforms count projection cache misses
and approved SQL repairs. Internal ledger operations, inventory maintenance,
planning and adapter-internal queries are outside those counts. The retry pool
covers contention, transient errors, denial and generation refresh. The deadline
is cooperative. Set timeouts on all adapters because blocking calls cannot be
interrupted. Inspection performs no supply request or durable write and needs
prior publication receipts for completion.

Inspect `report.audits`, `events`, `verified`, `used` and `reason`. Request events
distinguish key or full resupply from read retries and awaiting supply. The
nested `result` is a snapshot Result or daily Progress when available.
Snapshot `partition_complete` covers this cut. Daily progress covers the whole
calendar through the store horizon. `complete` also requires no known pending
scopes for this job in these stores. It cannot certify unscheduled dates or
undiscovered corrections. Check `outstanding` after a successful partition.
Early failures may occur before inventory can be read. Always treat a false
complete flag as a hold. Retry the same call on the next tick for temporary
failures, missing supply or exhausted budgets. Investigate persistent conflicts,
drift and missing evidence before issuing a new cut.
