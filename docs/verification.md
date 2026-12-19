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
        seconds=15,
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
The wrapper polls a pristine table after driver exit for about half of `seconds`
and limits each catalog subprocess to `seconds` (integer 2–120). Allow additional
task time for preflight, History Server collection, rechecks and process startup.
A full Arrow scan and sorted records use memory proportional to the output
and O(n log n) sorting time. Use this for bounded exports.

## Optional final rejection evidence

Iceberg and a connection reset alone cannot certify that an in-flight request
will never commit. Without additional evidence ambiguous failures remain held.
Ordinary pre-write failures such as memory exhaustion can still use the existing
History Server proof, commit check and adjustment rules.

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
named `<request>.json` by the end of post-exit polling. It can correlate the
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
