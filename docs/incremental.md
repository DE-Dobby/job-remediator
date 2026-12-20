# Resuming a bounded local collection

Run these commands from the repository root with Python 3.10+ and a local
filesystem that supports SQLite locking and durable commits.

```sh
export REMEDIATOR_ENV_FILE=/dev/null
python3 -m examples.incremental_local
python3 -m unittest discover -s tests -p test_incremental.py -v
```

The example collects an in-memory page sequence, an ordered UTF-8 CSV manifest
and a frozen SQLite table. Each reader fails once on request three. The example
compares every ordered mapping, including multiplicity, and the request sequence
against a clean collection. The SQL reader uses a bound composite lower bound,
a fixture-specific minimum and one row of lookahead. The CSV reader opens one
file per request. Version checks in this small demo reread the source bytes.
Request counts exclude these checks. Production adapters should use an immutable
snapshot handle or a trusted manifest with stable content identities.

## Application contract

```python
from remediator.incremental import Plan, Source, Page, collect

# Supply these values from trusted application configuration.
plan = Plan("orders", job, business_window, run_id, snapshot_id, query_revision,
            schema_revision, (("day", "str"), ("id", "int"), ("value", "str")),
            ("day", "id"), max_attempts, deadline_unix_seconds)
registry = {"orders": Source(current_snapshot, fetch, allowed)}
first = collect(destination, plan, registry, create=True, write=True)
inspection = collect(destination, plan)
# Only after deciding the interruption is safe to retry
result = collect(destination, plan, registry, write=True)
if result.status == "complete":
    compare(result.rows)
```

Persist the original plan separately in trusted configuration. Use one dedicated
database per run, a stable job name, a timezone-qualified business window and
an unambiguous run ID. Pin the query, ordering, adapter and page layout in the
query revision. Pin column definitions and conversions in the schema revision.
Choose one absolute deadline and total request budget across restarts. A new
plan or file can bypass those limits, so control these choices outside the API.

* Register only application-owned functions. Never build a registry, path, SQL
  expression, command or endpoint from observed data. The adapter must treat
  cursors as opaque data, validate them and bind query values.
* `allowed(plan) -> bool` checks local permission, current ownership, approval
  and stop state. It must be safe to repeat. The caller must maintain any
  external execution right through commit and set timeouts on callbacks. The
  deadline and stop checks are cooperative. A running callback cannot be
  preempted here. This API grants no Airflow or managed job privileges. Keep
  managed recovery under its existing policies, leases, budgets and write checks.
* `current_snapshot(plan) -> str` confirms availability and the pinned version.
  `fetch(plan, cursor) -> Page(snapshot, tuple_of_mappings, next_cursor)` must be
  read-only, deterministic and replayable against that exact snapshot. Raise
  `ExpiredCursor` for an expired token. None starts the first request. Only an
  outgoing None ends collection. An empty page with a fresh nonempty string
  continues. Empty terminal pages are valid.
* Return every declared column exactly once as a Python int or Unicode str.
  Use strictly increasing unique tuples under Python ordering, with a stable
  tie breaker. Reject malformed headers and ambiguous source conversions in
  the adapter. The reader guarantees completeness, snapshot isolation and
  truthful EOF. Missing source rows cannot be inferred from the receipts.
  A later arrival outside the snapshot requires separate reconciliation and
  a newly authorized run. A tie or regression within the stream holds the run.

## Durability and decisions

Creation is exclusive. Inspection opens an existing database read-only and
never calls a source. It verifies local evidence only. Write mode checks the
registered source, including on completed replays. Each request reserves one
attempt durably before fetching. A crash or contention may consume an attempt
without a request. SQLite BEGIN IMMEDIATE serializes writers during fetch and
landing. A changed connection-local data_version across a commit gap fences
a stale writer. Each page commits its positional JSON rows, receipt, chained
digest, next cursor and progress together. Reopening scans the entire prefix,
checks actual ordered values, schema, identity, cursor links and checksum,
then resumes at the first uncommitted request. A new completion also reads
back the committed rows. Allow memory for the full dataset and verification.

* `ready` means a verified incomplete prefix in inspection mode. Check policy
  and remaining attempts before opting in. `complete` exposes ordered mappings
  in `rows`. Other results expose an empty tuple. Treat rows as sensitive.
* `held` stops work. `pages`, `count` and `attempts` describe available evidence
  and may be zero or incomplete when verification or commit failed. Inspect
  again after `commit_unknown`, `busy` or `superseded`. A hot rollback journal
  may need an authorized writable reopen. Resolve `adapter` errors before
  retrying. Preserve the original database on identity, token, order, budget,
  deadline, schema or receipt failures. Never reset a checkpoint automatically.
  A crash during initial creation can leave an uninitialized file requiring
  review. Holds are returned to the caller, who owns incident history and
  decisions about further invocations.
* Keep the directory private and stable. Database rows, cursors and journals
  are plaintext. Log only status, reason and counters. The digest detects
  accidental inconsistencies. Trusted storage and exclusive application
  control are required against replacement, coordinated edits and rollback.
  Atomicity covers only this SQLite landing. External append, downstream
  writes and separate stores require their own commit evidence.
