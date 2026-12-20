# Resume a Python batch

Use Python 3.10+, a POSIX local filesystem with directory flock and hard links,
and SQLite with FTS5 for the search example. After [installing](install.md),
run `python -m remediator.daily_example`. The [example](../remediator/daily_example.py)
uses temporary stores. The first call publishes one of twelve snapshots. The next
publishes eleven and the last verifies all twelve with a zero write budget.

## Connect an existing job

Provision once with `catchup.initialize(store, job, revision, start)` and record
`catchup.plan(store).store_id` separately in trusted policy. Use absolute resolved
Paths in an exclusive directory. Keep each database, CSV directory and ledger
separate. Use a new set for each job and rule revision. Call this function from
your existing scheduler with a trusted policy and independent source evidence.

```python
from remediator import daily
from remediator.multi_sink_local import CsvSink, SQLiteSink

def on_batch(root, cutoff, deliveries, exceptions, policy):
    sinks = {
        "warehouse": SQLiteSink(root / "warehouse.db"),
        "export": CsvSink(root / "exports"),
        "search": SQLiteSink(root / "search.db", search=True),
    }
    return daily.run(
        root / "history.db", root / "receipts.db", sinks,
        as_of=cutoff, inputs=deliveries, states=exceptions,
        approved_store=policy.store_id, approve_sql=policy.review_plan,
        authorize=policy.allow_snapshot, fenced=policy.still_owner,
        budget=policy.remaining,
    )
```

* Supply only changed days as pairs of [complete Source and verified
  digest](catchup.md). Materialize row deltas upstream against a pinned version.
  For example, a sale attributed to January 1 that arrived January 3 can be
  included in `Source("2026-01-01", "2026-01-03", 2, "v2", (("a", 8),))`.
  Use the independent producer manifest for its digest. An empty tuple is an
  explicit zero. Missing dates, pending verification and errors block dependent
  outputs. A hold on an accepted day needs a higher verified generation.
  Replay unacknowledged deliveries after interruption. Inventory operations
  commit separately. Never acknowledge a call that raised.
* `daily.run(store, ledger, sinks)` only inspects. The pinned store and active
  fence permit inventory updates. Return exactly True from review_plan(plan)
  only for an approved SQL diff. Existing integrity and recovery_flow reviews
  remain the caller's responsibility. Check their decisions inside policy.
  A publication requires its own allow_snapshot(name, snapshot) and live
  still_owner() at the commit guard. Pin trusted destinations in configuration.
  Budget counts external commit guards across outputs, including ambiguous
  attempts. Zero allows receipt reconciliation. Approval does not bypass conflicts.
* Read `progress.sql.days`, `.latest`, `.blocked`, `.collected_through`
  and `.verified_through` for supply and SQL evidence. Inspect
  `progress.publications[kind, partition].states` for each destination.
  `progress.published_through` is the contiguous checked prefix, including
  monthly verification at the evaluated month end. It can regress. Release the
  full cutoff only on `progress.complete`. Independent dates may finish first.
  On unknown commit outcomes invoke again with the same inputs and identities.
  A conflict requires investigation. Never delete a ledger to force a retry.

## External adapters

Use `daily.Destination("warehouse-v1", client.read, client.publish)` in the
mapping for an external client following the [Sink contract](multi-sink.md).
For a runnable wrapper see instrument in daily_example. Read the actual head
and all sorted string pairs. Return None only for confirmed absence. Under
exclusive access compare the head with previous, reject equal or newer
generations, call guard once, and publish expected atomically. Raise on
uncertainty. Acknowledgments alone do not prove consumption.

Use `daily.publication(output, {s.day: s for s in progress.sql.latest})`
to derive the Batch and its stream. Each detail, daily, rolling7 and monthly
output has a separate stream per partition. Values are decimal integer strings.
Generation is the cutoff ordinal plus the sum of contributing source generations
and must fit a positive signed 64-bit integer. Each call checks retained history,
serializes cooperating writers by directory and holds the SQL snapshot while
visiting destinations. Size history and callback timeouts accordingly. Avoid
recursive calls. There is no distributed transaction. Gate readers on fresh
verification and pin versions. Old blocked values may remain visible.

## Test the installed package

Install the test extra or pytest 9. Use a clean environment with no production
access. From outside the checkout run the following. The last command must
fail with writes=2, expected=1 for an identical CSV replacement.

```sh
export REMEDIATOR_ENV_FILE=/dev/null
python -m pytest --strict-markers -p remediator.pytest_recovery --pyargs remediator.daily_markers -k 'not negative_control'
python -m pytest --strict-markers -p remediator.pytest_recovery --pyargs remediator.daily_markers -k negative_control
```

[Recovery testing](recovery-testing.md) covers isolation, fault points and evidence.
