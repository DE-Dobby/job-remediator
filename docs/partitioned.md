# Recover one batch in bounded chunks

Keep an unsafe retry on hold. When the original job is too large or its side
effects could repeat, an operator can separately approve a pure calculation
over a known batch. `remediator.partitioned.recover` stages the entire result
in memory. It neither dispatches the job nor writes to a destination.

Use this only for independent rows with one result per unique source key.
First verify the complete, immutable source version against trusted evidence.
A missing row in a truncated input is invisible to this helper. Exclude joins,
windows, aggregates, filters, shared state and cross-row dependencies.

## Example

Run this example with Python 3.10+ from the checkout. The local permit and
independent reference values are fixtures for a single reviewed batch.

```python
from remediator import partitioned

rows = ((9, 120), (2, 85), (7, 50))
approved = {("orders-v4", "double-v1")}
expected = {9: 240, 2: 170, 7: 100}


def authorize():
    return ("orders-v4", "double-v1") in approved


def process(chunk):
    return [(item, amount * 2) for item, amount in reversed(chunk)]


def verify(source, result):
    return result == [(item, expected[item]) for item, _ in source]


staged = partitioned.recover(
    rows, chunk_size=2, max_chunks=2,
    process=process, verify=verify, authorize=authorize,
)
assert staged == [(9, 240), (2, 170), (7, 100)]
```

## Caller responsibilities

* Bind `authorize()` to live permission for the exact source, calculation,
  limits and intended destination. It must return `True` before the source is
  read, before each chunk and again before the list is returned. A hold on the
  original job grants no permission.
* Supply a nonempty iterable of plain lists, tuples or dictionaries. Select
  the key by position (default `key=0`) or dictionary field (such as `key="id"`).
  Keys must be integers or nonblank strings. Values may include nested plain
  lists, tuples and dictionaries, strings, integers, finite floats, booleans
  and `None`. Dictionary field names must be strings or integers.
* Keep `process(chunk)` deterministic and free of side effects. For example,
  calculate rows in an isolated SQL query. The helper checks the exact key
  set of each chunk, restores source order and gives `verify(source, result)`
  separate lists. Verify every field independently, including types where
  relevant. Return only `True` on a complete match. Treat both lists as read-only.
* Set positive integer limits. At most `chunk_size * max_chunks` source rows
  and one result per input row are accepted. The helper reads at most one
  extra row to detect overflow in each iterable. Smaller chunks limit each
  calculation. Memory still scales with the whole input and output. Bound
  record sizes, query costs and callback runtime separately.
* On `partitioned.Blocked`, keep the entire batch on hold. A successful return
  means only that the calculation passed. Before publication, reconcile any
  prior writes and recheck authorization and the source generation. Use an
  atomic, idempotent writer for the whole batch and verify the committed data
  by reading it back. Never append individual chunks.
