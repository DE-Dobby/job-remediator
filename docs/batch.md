# Verify a delivery before writing it

Use `remediator.batch.Batch` when a producer closes a complete set of rows
once per business date and your existing Python job writes those rows. A
delivery can lose some or all rows in transit. The sender and receiver can
use [separate storage](#separate-storage) and exchange bytes over an existing
application connection. A job with a shared local directory can keep using
that directory without a service.

Run `python -m examples.batch` from the checkout with the package installed.
The [example](../examples/batch.py) uses temporary databases. It blocks a
partial delivery, refuses an unapproved recovery, then verifies the rows in
the application's own table after recovery and a replay.

## Stop before loading a bad delivery

On the producer, call `seal` only after a successful, complete read, **before**
any transport or filtering that could lose rows.

```python
from remediator.batch import Batch

batch = Batch(state_dir, "orders", day, key="id")
batch.seal(original_rows)
```

In the receiving job, construct the same batch and pass the returned rows to
the existing writer. Both processes can use the same constructor independently.

```python
from remediator.batch import Batch

batch = Batch(state_dir, "orders", day, key="id")
write_orders(batch.check(delivered_rows))
```

The default close stores key and value fingerprints. No raw rows are retained
and `check` does no writes. An empty delivery passes only against a matching
empty close. Missing evidence and mismatches raise `BatchBlocked`. Let the
exception stop the job. Re-deliver the complete input and run it again. Never
treat a failed input read as a successful empty read.

## Restore missing keys in the same run

Opt in at the producer **when first closing** that date. This saves rows in
the same SQLite transaction as the close.

```python
batch.seal(original_rows, retain=True)
```

Inside the receiving job's existing write lock, call:

```python
rows = batch.repair(delivered_rows, allowed=may_repair, fenced=still_owner)
write_orders(rows)
```

* Supply two live, zero-argument functions. `may_repair()` must return exactly
  `True` while archive reads and staging are authorized. `still_owner()` must
  return exactly `True` while this writer holds exclusive ownership. Keep that
  ownership and check permissions through the business commit. A transaction
  flag alone is insufficient on a database that allows concurrent writers.
* Recovery requires a retained close, even for a complete delivery. It requests
  only missing keys, uses the existing [recovery journal](recollection.md),
  and reads back the staged result before returning. Duplicate keys, changed
  values, unexpected rows, conflicting closes and unverifiable repairs stop
  the job. Input validation errors can also raise `ValueError`.
* A successful call covers the requested date through staging. The application
  still owns its transaction, retries, post-write checks and downstream
  scheduling. Make the writer idempotent. The library never marks a business
  write as complete or changes the source rows.

## Separate storage

Run `python -m examples.batch_exchange` from the checkout. This
[loopback HTTP example](../examples/batch_exchange.py) sends only the normal
delivery and a port to a new consumer process. It restores one missing order
before committing to a business table. Each process owns its own directory.
The example uses synthetic data and fixed permissions on one machine.

**Producer.** Register the following function with an existing authenticated
request handler for this job and date. The application chooses the producer,
the date, the directory and the permissions. Keep the same producer state
available for retries.

```python
from remediator.batch import Batch

sender = Batch(sender_state, "orders", day, key="id")
sender.seal(original_rows, retain=True)

def handle_request(body: bytes) -> bytes:
    return sender.respond(body, allowed=may_serve)
```

`may_serve()` must return exactly `True` for a caller authorized to read
this close and its retained rows. Enforce access to the entire batch at the
endpoint. A consumer with archive access can request any key in this batch.
Handle `BatchBlocked` as a failed request without returning data.

**Consumer.** Supply a synchronous `bytes -> bytes` function that calls that
endpoint. Pass the response body through unchanged. Raise on a timeout or
unsuccessful response. Include the normal application authentication and set
transport timeouts and message size limits appropriate for this batch.

```python
from remediator.batch import Batch

batch = Batch(receiver_state, "orders", day, key="id", exchange=call_producer)
rows = batch.repair(delivered_rows, allowed=may_repair, fenced=still_owner)
write_orders(rows)
```

* For verification alone, omit `retain=True` and use `batch.check(delivered_rows)`.
  Both methods first send a digest of the received rows in delivery order.
  An exact match needs only a small confirmation. The receiver reconstructs
  the manifest and verifies the sender's seal and checksum. A mismatch,
  including a change in order, returns the full manifest containing a pair
  of fingerprints per row. Its size may exceed the size of short rows.
  Verification performs no archive reads and writes no consumer state.
* Recovery requests only the missing keys. A complete delivery needs one
  exchange. A partial one normally needs two. A lost row reply can cause a
  bounded retry. A failed manifest request stops the call. A disconnected
  receiver never falls back to a local archive or silently accepts old staging.
* The receiver keeps its staging database and journal. On recovery it also
  records the immutable close checksum in `receipts.db`. Subsequent recovery
  and check calls reject a conflicting close for that date. A check before
  the first recovery relies on the trusted producer's current close.
* Use a trusted channel that authenticates both sides, such as an existing
  service connection. The library does not start a server or manage transport
  authentication. The manifest, requested keys and row responses are sensitive.
  The consumer's approved staging can contain a full copy of the business rows.

## Input and storage contract

* Use a nonempty job name, an ISO date such as `"2026-01-02"`, and the same
  key selector on both sides. For lists or tuples the key is a zero-based
  column (default `0`). For dictionaries use a field name. Keys are unique
  integers or nonblank strings. Integer `1` and string `"1"` are distinct.
* Use finite JSON values, string field names and valid UTF-8 text. Outer
  tuples remain tuples. A delivery must use the producer's row type. Complete
  deliveries keep their order. Repaired deliveries follow the original row
  order. Dictionary field order is preserved for each row as received or
  restored. Key fields determine identity.
* The same close can be retried. Changing rows, row order, key selector or
  retention for the same job and day is rejected. Each batch must fit in
  memory. Use a dedicated local directory with SQLite and advisory file locking
  support. Protect `source.db`, `receipts.db`, `ledger.db`, `ledger.db.recovery` and
  `staging.db` as sensitive data. With retention enabled, the archive and
  recovery files can contain full plaintext rows. The application controls
  access, backups and expiry. Checksums detect accidental changes. The source
  and storage must be trusted.
* A row missing before the producer close is invisible here. If dates can
  be corrected, if the job uses stronger intake or witness checks, or if the
  archive lives in another system, use [recollection.recover](recollection.md)
  with your actual providers. Do not substitute this producer-only check for
  an existing stronger evidence policy.
