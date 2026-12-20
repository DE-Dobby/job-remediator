# Resuming a daily publication

Use this Python API for small, validated, complete daily results. Give all workers
the same durable SQLite ledger path on a local disk and dedicated output paths.
Run `python -m examples.multi_sink` for a disposable three-destination example
(requires SQLite FTS5). The following function can run after every batch.

```python
from remediator.multi_sink import Batch, Target, digest, reconcile
from remediator.multi_sink_local import SQLiteSink, CsvSink

def finish(root, day, version, generation, inputs, totals, permit, producer_fenced):
    batch = Batch("orders", day, version, "rules-3", generation, digest(inputs))
    targets = {
        "db": Target(SQLiteSink(root / "totals.db"), totals),
        "export": Target(CsvSink(root / "daily"), totals),
    }
    args = (root / "receipt.db", batch, targets)
    result = reconcile(*args, apply=True, budget=2,
                       authorize=permit, fenced=producer_fenced)
    if result.complete:
        return reconcile(*args).complete
    return False
```

- Supply a pathlib root and YYYY-MM-DD day. Use immutable input versions and a
  code/rules revision. Compute the input digest over canonical JSON-compatible
  data with string keys or supply a trusted upstream content digest. Validate
  completeness and uniqueness before constructing each string-to-string map.
  Empty maps commit a version with zero items. Keys must be nonblank. Avoid NUL.
- The first apply reserves the job/day/input version/revision even if no writes
  are allowed. The manifest pins the input digest, positive generation, target
  names, stable physical identities and per-target sorted row digests. Retries
  must replay that request. For corrections change the input version or
  revision and allocate a strictly larger generation per job/day. Reservation
  immediately supersedes older requests, including incomplete ones. A changed
  request or stale reservation raises `Conflict`. Handle ledger errors as a stop.
- By default reconcile only reads. Apply checks `permit(name, snapshot)` and
  `producer_fenced()` before staging and again under target exclusion immediately
  before publication. Both must return True. Bind these to current scope,
  approval, capacity and an externally enforced fence against original writers
  and outstanding requests. Hold the fence throughout. Never infer exclusion
  from a timeout. The integer budget limits guarded attempts per invocation,
  including ambiguous commits. Enforce shared quotas in the caller. Use fast,
  repeatable callbacks. An optional observer receives `before_commit` immediately
  before commit and `after_commit` after a successful return before ledger update.
  Observer exceptions interrupt the run.
- A caller may retry the same manifest after resolving a failure. Each invocation
  tries each missing destination at most once. `blocked` means a guard denied
  the attempt. `unknown` means read failure and `uncertain` means an exception
  without visible success. `pending` means missing output. Investigate
  `drift`, `conflict` and `superseded` before issuing a correction. Verified
  history prevents automatic recreation of a deleted acknowledged version.
  No automatic rollback or deletion occurs.

## Consumer contract

Use read-only `reconcile(ledger, batch, targets).complete` as the receipt.
It requires a recorded completion and fresh exact comparisons of every latest
snapshot, including stream, generation, manifest-bound token and rows. The
ledger's complete column alone is historical. Apply with zero budget can
record a missing receipt after a crash. Each destination becomes visible
independently. Readers that ignore the receipt may see partial publication.
Pin the checked generation for subsequent reads or synchronize with writers.
There is no distributed transaction or protection against a compromised ledger.
Keep immutable history, trusted directories and stable identities. One ledger
serializes cooperating apply operations during each destination attempt.
Large snapshots and slow remote calls can block other writers.

## Destinations

Use distinct stores. SQL consumers select the latest generation in
`ms_versions` by stream, then read `item,value` from `ms_items` filtered by
both stream and generation. `PostgresSink(socket_dir, port, database, user)`
uses psycopg2 with a dedicated local Unix socket, public schema and transaction
advisory lock. SQLite uses a write transaction. `SQLiteSink(path, search=True)`
uses a separate FTS5 database and verifies stored documents. Query with MATCH
and filter by stream and generation. Search relevance and internal index
integrity need separate tests. CSV uses POSIX flock and a hard link from a
synced temporary file. The highest numeric `<stream>-<generation>.csv` begins
with stream, generation and token, then a key,value header and sorted data.
A crash may leave ignored temporary files.

Implement `Sink` for other stores. Use a stable nonsecret identity and
`read(stream)` from the consumer view. Return None only for definite absence,
raise on ambiguity and return a Snapshot with sorted tuples otherwise.
In `publish(expected, previous, guard)`, recheck the previous head, reject
equal or newer generations, invoke guard once and propagate denial before any
visible effect. Atomically condition publication on the prior head and use
expected.token for idempotency. An object store could publish an immutable
object via a conditional manifest update. A search service needs a fenced
version switch and consumer visibility checks. Neither service is required.
Return only after commit. Lost responses are reconciled through reads.

Run `python -m unittest discover -s tests -p test_multi_sink.py`.
Set MULTI_SINK_PG_BIN to a local PostgreSQL bin directory with initdb and
pg_ctl and install psycopg2-binary to include the isolated socket-only test.
