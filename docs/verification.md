# Verify an exclusive Iceberg append

The Python `spark_submit.submit` wrapper accepts an optional `verification` dictionary.
Omitting it keeps the existing exit-code behavior for ordinary jobs. Once enabled,
keep it on every try. Run `remediator db-init` first, including on existing ledgers.
Migration 27 adds nullable attempt evidence and reserves each table UUID for one
first attempt in that ledger. Deploy the same code on all workers and judges.

## When this contract fits

Use one synchronous client-mode batch submission per task and a **new, empty,
exclusive table for one immutable input version**. All required computation and
validation must precede a single final append. No other writers, asynchronous
submissions, maintenance, snapshot expiry, rollbacks, post-write work or other
side effects are allowed. Enforce these conditions through catalog permissions,
job review and admission control. The wrapper cannot discover hidden side effects.
A nonzero driver exit can become success once that final effect is proved. Keep
jobs with shared tables, multiple sinks or required later steps on the ordinary path.

Use a trusted upstream manifest generated before submission. Pin it to the scheduler
run, input version, target and original table UUID. Derive the expected records
independently from that input and the business transformation. Never derive them
from the sink, a sampled result, or the possibly faulty driver's output. Give a
new scheduled input its own table and update the declaration before starting it.
Do not change declarations while a run is in progress.

Merge this example into the full file used by `remediator declare-outputs`.
The loader closes declarations absent from that file.

```yaml
jobs:
  - scheduler: airflow:local
    workflow_id: exports
    task_id: load
    job: orders
    external_writes: none
    outputs:
      - kind: iceberg_table
        identifier: lake.sales.orders_batch_42
        write_mode: append
        rerun_safe: "no"
        commit_check: iceberg
        write_evidence: "on"
```

Install the Iceberg extra and PyArrow. Configure PyIceberg's `lake` catalog on
workers and judges to see the same authoritative table as Spark. Grant read
access to the catalog, metadata, manifests and data files. Use the built-in
Iceberg check without a command override. The Spark driver needs append access.
Use `REMEDIATOR_SCHEDULER=airflow:local`, `REMEDIATOR_SPARK_COLLECTOR=airflow_log`,
`REMEDIATOR_WRITE_EVIDENCE=on`, and configure [Airflow API and log access](airflow.md)
and the History Server. Keep the default hold on unjudged failures.

## Airflow task and driver

The upstream producer can compute `expected` with
`remediator.verification.digest(expected_records)`. Supply a list of flat dictionaries
with string column names and integer, boolean, string or null values. The digest
covers every column, value and occurrence, independent of row ordering. Use
`digest([])` only for an independently established empty result.

```python
from airflow.sdk import get_current_context, task
from remediator import spark_submit
from remediator.adapters.airflow import Remediate, before_retry

@task(retries=1, retry_policy=Remediate("orders", mode="sync"))
def load(manifest):
    context = get_current_context()
    before_retry(context, task_log=True)  # once, before any task work
    contract = dict(
        run_key=manifest["run_key"],  # must equal context["run_id"]
        version=manifest["source_snapshot"],
        target="lake.sales.orders_batch_42",
        table_uuid=manifest["table_uuid"],
        expected=manifest["expected"],
        seconds=25,
        exclusive_final_append=True,
    )
    result = spark_submit.submit(
        "orders", ["orders.py", contract["version"], contract["target"]],
        context=context, verification=contract,
    )
    if not result.ok:
        raise RuntimeError("orders submission or output verification failed")
```

Use a non-secret version string. The driver must read exactly that version.
After all required steps, with `df` the final DataFrame, use the actual version
read from the source as `version` and the declared destination as `target`.

```python
import os

request = os.environ["JR_REQUEST"]
print(spark.sparkContext.applicationId, flush=True)
if df.isEmpty():
    print("JR_EMPTY", request, version, flush=True)
else:
    (df.writeTo(target)
       .option("snapshot-property.jr-request", request)
       .option("snapshot-property.jr-input", version)
       .append())
```

The wrapper generates a fresh request ID per attempt. Keep one unambiguous Spark
application ID in the captured driver tail. An empty no-op requires a clean exit,
the matching marker and a pristine table. For an append, the reader requires the
sole current root append, matching request, version and Spark application ID,
and the entire expected multiset. A later attempt cannot supply that evidence.

## Time and load limits

Verification is off unless the wrapper receives the contract. The required
`seconds` field (integer 2–120, no default) limits **each verification phase**.
Use 25 for a potential 20-second delay when the remaining task budget allows
for the scan and all other work. Do not change a contract between attempts.

* Preflight starts one isolated reader and requires an immediate pristine
  result. The reader stays idle during Spark execution to reuse loaded modules.
  Budget memory for this process alongside Spark. It opens the catalog afresh
  on each inspection and exits after the post-driver phase.
* Post-driver polling starts after History Server collection. A monotonic
  deadline includes IPC, any startup, reads, full scan and process exit.
  One-shot rechecks at judgment and dispatch each have their own deadline.
  A late response is discarded. The parent reserves 100 ms for forced cleanup
  and reaps the child. OS process creation or uninterruptible I/O may still
  delay return, so also configure a scheduler execution timeout.
* The old polling loop used only half the budget (about 7.5 s for 15).
  The reader now stops scheduling polls with roughly one second left
  (one quarter of shorter budgets). It waits at least 250 ms between
  inspections, spreading up to 60 inspections across the window. A matching
  scan also refreshes the table. These limits count inspections, not backend
  requests or catalog library retries. Completion, mismatched data and
  proved pre-write failures need no further polls after a conclusive read.
  An unconfirmed nonempty result can take longer than in earlier releases.
* Spark execution, ledger access, History Server requests and scheduler hooks
  are outside the catalog budget. Allow time for all of them. Verified jobs
  recheck an incomplete History Server application after 0.25, 0.5, 1 and 2
  seconds, then every 3 seconds within `REMEDIATOR_HISTORY_WAIT_S` (default 20).
  HTTP calls have separate timeouts. An incomplete history cannot certify
  that a write never started.

A full Arrow scan and sorted records use memory proportional to the output
and O(n log n) sorting time. Use this for bounded exports. An empty snapshot
is rejected. An intentional empty result must take the no-op path above.

## Optional final rejection evidence

Iceberg and a connection reset alone cannot certify that an in-flight request
will never commit. Without additional evidence ambiguous failures remain held.
For a pre-write retry the wrapper must persist evidence from the completed
History Server record for the unique application (`no_write_query` or
`write_stage_not_started`). Judgment and dispatch require matching evidence
and retain the commit check, policy and adjustment rules. A task log or
memory error alone is insufficient. Attempts from an older wrapper without
the new evidence can be held. Connection loss and unknown commit state still
require authoritative rejection to retry.

For automatic retry of a lost request, an independent authoritative writer
gateway must track the submitted `jr-request` and enforce exclusive ownership
for the entire logical input across retries. It must permanently fence the old
request, including internal retries and queued deliveries, confirm terminal
non-application and exclude competing writers through the replacement attempt.
If any of that is unavailable, leave this option unset. No timer, operator
approval, empty lookup or client error is a rejection certificate.

Configure `REMEDIATOR_FINAL_RECEIPTS` as a trusted local directory on workers and
judges. Only the authority may write it. Give the job and the remediator no write
access. The authority must atomically publish a small immutable regular file
named `<request>.json` (at most 64 KiB, no symlink) before the last poll.
Each poll checks the receipt before reading the table. A matching receipt
and a subsequent pristine read end the wait immediately. Malformed or stale
receipts cannot grant permission. The authority can correlate the
request with the registered contract in `attempt.verification`. The exact JSON
payload is given by this Python expression.

```python
dict(request=request, contract=contract, state="terminal_absent_fenced_exclusive")
```

There is no built-in issuer. The file attests to enforcement by the gateway.
The consumer cannot implement fencing by reading a file. Preserve the receipt
through dispatch. Judgment, claim, the Airflow hook and submission check it
again alongside fresh table reads. A changed declaration, expired approval,
budget, pause, duplicate claim or contradictory write evidence can still block
execution. See [review and dispatch](review.md).

## Inspect a run

```sql
SELECT job_run_id, try_number, state, verification->>'request' AS request,
       verification->>'rc' AS driver_rc, verification->>'result' AS result,
       verification->>'outcome' AS recovery
FROM attempt WHERE verification IS NOT NULL ORDER BY job_run_id, try_number;
```

`original confirmed` means that a failed driver already produced the exact effect.
`retry verified` records a verified replacement with a clean exit. The wrapper
returns normally to the task and never sets Airflow state. Missing, incorrect
or unverifiable output prevents success and override promotion. Raising on a
failed result lets Remediate record the hold and send its normal notification.


For a held attempt, check the immutable input and table UUID, then compare
the original request and application against the current snapshot. With a
trusted, unchanged `attempt.verification` JSON object loaded as `proof` from
that specific attempt, run a single read-only comparison on the worker.

```python
from remediator.verification import probe
print(probe(proof))
```

A later `complete` here means the original append is visible and exact now.
Count it separately from in-window recovery. This comparison changes neither
the ledger nor Airflow and cannot validate an empty no-op or other side
effects. A pristine read cannot distinguish loss from delay. Check the
authoritative gateway for permanent rejection and exclusive ownership.
If no guarantee exists, keep the hold. Never clear the task or submit a
replacement on the strength of this comparison.

## Local regression

Use a dedicated disposable PostgreSQL database via `REMEDIATOR_TEST_DSN`,
the test requirements and the supported Airflow SDK. Run
`python -m pytest -q tests/test_verification.py tests/test_write_evidence.py --durations=15`.
The integration tests use a local SQLite Iceberg catalog, a subprocess Python
driver, simulated gateway receipts and simulated History Server and scheduler
responses. The delayed append case includes a real 20-second timer. These
tests do not measure a Spark deployment or establish gateway enforcement.
