# Verify a delivery before writing it

Use `remediator.batch.Batch` when a producer closes a complete set of rows
once per business date and your existing Python job writes those rows. A
delivery can lose some or all rows in transit. The sender and receiver need
the same dedicated, persistent local directory. No separate service is required.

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
  support. Protect `source.db`, `ledger.db`, `ledger.db.recovery` and
  `staging.db` as sensitive data. With retention enabled, the archive and
  recovery files can contain full plaintext rows. The application controls
  access, backups and expiry. Checksums detect accidental changes. The source
  and storage must be trusted.
* A row missing before the producer close is invisible here. If dates can
  be corrected, if the job uses stronger intake or witness checks, or if the
  archive lives in another system, use [recollection.recover](recollection.md)
  with your actual providers. Do not substitute this producer-only check for
  an existing stronger evidence policy.
