# Recover one batch in bounded chunks

Keep an unsafe retry on hold. When the original job is too large or its side
effects could repeat, an operator can separately approve a pure calculation
over a known batch. `remediator.partitioned` verifies it in chunks. It neither
dispatches the job nor writes to a destination.

Two functions, for **independent per-row calculations only**:

| Function | Memory | Result |
|---|---|---|
| `recover_stream` | one chunk of source and result, whatever the batch size | each verified chunk goes to your `stage` callback; returns the row count |
| `recover` | the whole source and result (up to `chunk_size * max_chunks` rows) | one list of verified records |

Choose `recover_stream` for anything that should not fit in memory. A held decision
for a batch of an [unverified size](classifier.md#measuring-the-input) names the chunk
size to use: the largest size verified to work in that setting.

First verify the complete, immutable source version against trusted evidence.
A row missing from the input is invisible to this helper, and so is a row
missing from every record it is compared with ([known limit](limitations.md#python-batch-recovery)).

## What it refuses

It never runs a join, an aggregation, a window, a filter or anything else that
combines rows, because it cannot verify those chunk by chunk. A refusal is a
`Blocked` with a message that says why:

* `computation="join"` (or any value except `"per_row"`) is refused before a row is read.
  `recover_stream` requires you to state it, so the choice is visible in the code.
* The output of a chunk must hold exactly one row for each input key. A filter,
  an aggregate or a join changes the row set and is refused with
  `output keys differ from source: the calculation is not one result per input row`.
* `recover_stream` recalculates the first chunk in reverse order and its first half
  alone. A row whose value changes was combined with its neighbours (a window,
  a total carried on each row) and the batch is refused. This costs two more
  `process` calls per batch. It is a smoke test, not a proof; `verify` stays the
  authority. `probe=False` turns it off.

## Example, streaming

Run this example with Python 3.10+ from the checkout. The local permit and
independent reference values are fixtures for a single reviewed batch.

```python
from remediator import partitioned

# Keys must be strictly ascending (ORDER BY id), all integers or all text.
rows = ((2, 85), (7, 50), (9, 120))
approved = {("orders-v4", "double-v1")}
expected = {9: 240, 2: 170, 7: 100}
staged = []                      # a staging table or file in real use


def authorize():
    return ("orders-v4", "double-v1") in approved


def process(chunk):
    return [(item, amount * 2) for item, amount in reversed(chunk)]


def verify(source, result):
    return result == [(item, expected[item]) for item, _ in source]


count = partitioned.recover_stream(
    rows, chunk_size=2, max_chunks=2, computation="per_row",
    process=process, verify=verify, authorize=authorize,
    stage=lambda index, records: staged.extend(records),
    discard=staged.clear,
)
assert count == 3 and staged == [(2, 170), (7, 100), (9, 240)]
```

`recover` takes the same arguments without `stage`, `discard` and `probe`, accepts any
key order, validates the whole source before it calls `process` and returns the list.

## Caller responsibilities

* Bind `authorize()` to live permission for the exact source, calculation,
  limits and intended destination. It must return `True` before the source is
  read, before each chunk and again before the function returns. A hold on the
  original job grants no permission.
* Supply a nonempty iterable of plain lists, tuples or dictionaries. Select
  the key by position (default `key=0`) or dictionary field (such as `key="id"`).
  Keys must be integers or nonblank strings. Values may include nested plain
  lists, tuples and dictionaries, strings, integers, finite floats, booleans
  and `None`. Dictionary field names must be strings or integers.
* `recover_stream` needs the source in strictly ascending key order and all keys of one
  type. That is how it finds a duplicate without remembering every key. Any other
  order is refused.
* Keep `process(chunk)` deterministic and free of side effects, and callable more than
  once on the same rows. For example, calculate rows in an isolated SQL query.
  The helper checks the exact key set of each chunk, restores source order and gives
  `verify(source, result)` separate lists. Verify every field independently, including
  types where relevant. Return only `True` on a complete match. Treat both lists as read-only.
* `stage(index, records)` must write to an isolated area that nothing reads until
  `recover_stream` returns. On a refusal `discard()` is called once, best effort;
  also drop the area yourself if the process dies in between.
* Set positive integer limits. At most `chunk_size * max_chunks` source rows
  and one result per input row are accepted. The helper reads at most one
  extra row to detect overflow in each iterable. Bound record sizes, query costs
  and callback runtime separately.
* On `partitioned.Blocked`, keep the entire batch on hold. A successful return
  means only that the calculation passed. Before publication, reconcile any
  prior writes and recheck authorization and the source generation. Use an
  atomic, idempotent writer for the whole batch and verify the committed data
  by reading it back. Never append individual chunks.

## Error messages

Every failure is a `Blocked` with a short, fixed message. A callback that raises,
whatever it raises (`RuntimeError`, `KeyError`, or `Blocked` itself), is reported
by its name only: `the process callback failed; its message is withheld`, or
`... refused the batch ...` for a `Blocked`. The callback's own text, which may
hold a path, a row or a credential, never reaches the log or the caller.
