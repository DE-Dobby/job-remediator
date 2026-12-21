# Verify declared loads and reconcile uncertain writes

## Quick start

For a task whose Spark job writes one new Iceberg table per input. You declare it once;
every later run resolves its own table and expected rows. With this in place a run that
runs out of memory is retried with more, and only counts as done when its output is exactly
what was expected ([memory retry](oom-retry.md)).

**1. Install** where tasks run, and create the ledger:

```sh
pip install "job_remediator-0.1.0-py3-none-any.whl[airflow,iceberg]"   # docs/install.md
remediator db-init --create-db
```

**2. Settings** for every Airflow process (scheduler, DAG processor, workers), then restart:

```sh
export REMEDIATOR_DB_DSN=postgresql://user@host:5432/ops
export REMEDIATOR_POLICY=act
export REMEDIATOR_POLICY_INCLUDE=orders                 # your DAG ids
export REMEDIATOR_HISTORY_URL=http://history:18080/api/v1   # Spark event logs must be on
export REMEDIATOR_AIRFLOW_API_URL=http://airflow:8080
export REMEDIATOR_AIRFLOW_API_USER=remediator
export REMEDIATOR_AIRFLOW_API_PASSWORD=...              # from your secret store
export REMEDIATOR_OOM_RETRY_MAX=8g                      # optional: the largest memory a retry may use
export PYICEBERG_CATALOG__LAKE__TYPE=rest               # the catalog Spark writes to, as `lake`
export PYICEBERG_CATALOG__LAKE__URI=http://catalog:8181
```

Installing the package registers the policy with Airflow
([airflow.md](airflow.md#enable-it)). The API settings are used by `doctor --task` to read
the DAG; judging inside the task does not need them.

**3. Declare the task, once.** `job_outputs.yaml` (it lists every declared task):

```yaml
jobs:
  - workflow_id: orders          # dag_id
    task_id: load
    external_writes: none        # your statement: the task writes nothing but this table
    outputs:
      - identifier: lake.sales.orders_{ds_nodash}
        verify:
          expected: /data/manifests/orders_{ds}.json
          create_like: lake.sales.orders_template   # an empty table with the right columns
```

```sh
remediator declare-outputs job_outputs.yaml
```

**4. Your upstream step writes the manifest** for each date, from the source data, never
from the output:

```json
{"rows": [{"shop": "a", "total": 120}, {"shop": "b", "total": 75}]}
```

**5. The task.** Put `remediator spark-submit --` where `spark-submit` was, and give the
task at least one retry:

```python
BashOperator(task_id="load", retries=1,
             bash_command="remediator spark-submit -- --master spark://master:7077 "
                          "/jobs/orders.py {{ ds }}")
```

In the job, write the final result to the run's table, with one `append()`, after
everything else:

```python
result.writeTo(os.environ["JR_TARGET"]).append()
```

**6. Check before running**, where the tasks run:

```sh
remediator doctor --task orders.load --date 2026-03-01
```

Every `FAIL` and `warn` line says what is missing and what to do. A run that is held prints
the same reason in its task log, after `submission held:`.

## What a `verify:` declaration covers

| | |
|---|---|
| Output | one Iceberg table per input, new and empty before the run, written by one final append. Partitions of a shared table, overwrite, merge, files and JDBC tables are **not** verified this way (a PostgreSQL batch table has its own [explicit form](#receipt-free-postgresql-example)) |
| Submission | `remediator spark-submit` or `spark_submit.submit`, client mode. A `.py` application writing with `df.writeTo(...).append()` needs no other code; any other job must set `snapshot-property.jr-request` to `$JR_REQUEST` itself |
| `identifier` | `catalog.namespace.table` with at least one of `{ds}`, `{ds_nodash}`, `{run_id}`, `{conf.NAME}`, `{params.NAME}` |
| `expected` | an absolute path to a JSON file with `rows` or `digest` (and optionally `version`), or `module:function` called with the placeholder values, returning either. The path takes the same placeholders |
| `version` | optional. When given (here or in the manifest) the job must also set `snapshot-property.jr-input` to `$JR_INPUT_VERSION` |
| `create_like` | optional. Without it your upstream step creates the empty table |
| `seconds` | optional, 25: the time limit of each verification read |

Everything else (`kind`, `write_mode`, `rerun_safe: "no"`, `commit_check`, `write_evidence`,
`scheduler`) is filled in.

Each run fills the placeholders from its own context, so runs of one task may overlap; no
`max_active_runs=1` and no reload between runs. Two runs that resolve to **one** table (the
same date triggered twice) cannot both be verified: the second is held. A missing value,
an unreadable manifest, a table that already has data or a manifest changed between
attempts hold the run too; nothing is guessed. After fixing a setup problem, clear the task.

`{ds}` is the run's logical date (UTC); a manual trigger without one has no `{ds}`. A
`BashOperator` has the date and run id from Airflow's own variables; other values are
passed as `--var conf.day={{ dag_run.conf['day'] }}`. A job that produced no rows on purpose
prints `JR_EMPTY <request> <version or ->`, as [below](#airflow-task-and-driver).

Run `remediator db-init` before upgrading all workers and judges. Migration 27
adds attempt evidence and reserves each exclusive Iceberg table. Migration 28
adds the optional PostgreSQL batch table. The wrapper now requires the ledger
for **every named submission**, because an unavailable declaration cannot be
distinguished from an undeclared job. Unnamed commands have no ledger identity
and retain exit-code behavior. Always supply the scheduler identity for loads.

## Without a verification argument

A named `spark_submit.submit` with a declared `write_mode: append` now captures
the catalog state before launch. It requires client mode and one Iceberg target with the
built-in `commit_check: iceberg` and reviewed `external_writes: none`. Other
append configurations, unreadable baselines and changed declarations are held.
Jobs without append declarations (including undeclared reads and other
write modes) retain their normal exit-code behavior when the ledger is available.

For a clean driver exit, the reader expects a fresh append directly following
the captured snapshot on the same table UUID. It checks the Spark application
ID, the request property when present, and Iceberg's added record count.
Both reads have separate ten-second limits. This proves presence, not row
contents or end-to-end completeness. Conflicting writers or unreadable
metadata prevent success and override learning. A nonzero exit never becomes
success in this mode. An unchanged table without a trusted count is held as
`output intent unverified`. It does not establish loss.

### Automatically recognizing an empty append

For a local Python file launched through `spark-submit` in client mode,
a standard PySpark DataFrame V2 append can now confirm a legitimate zero
without `expected_rows`, a verification contract or a special log line.
Use the declared table identifier verbatim and still execute the final
append when the transformation produces no records.

```python
source = spark.range(4)
result = source.filter(source.id >= 9)
result.writeTo("lake.sales.orders_batch_42").append()
```

The launcher runs the original script and arguments in the same driver.
Like a direct local submission, it resolves the script path before execution
and runs the script as `__main__` through shutdown, including `atexit` callbacks.
The launcher adds a traceback frame. Process command lines and `sys.orig_argv`
can still show the launcher.
It instruments the matching Python `DataFrameWriterV2` in that process.
Spark's `Observation` measures a row count on the actual DataFrame consumed
by that append. It adds an aggregate to the existing action. It never runs
a separate count, repeats a nondeterministic transformation, collects the
dataset on the driver or scans the output table. The instrumentation adds
plan processing, per-row counting and up to two seconds to retrieve the
metric after the append. It needs a writable private temporary directory
shared by the wrapper and client driver.

The driver records one matching start and completion in the per-attempt
directory. The snapshot carries `jr-request` and `jr-observation`. The latter
binds the generated request, Spark application, destination and analyzed
plan for this action. The plan text is not stored. If the job already
supplies a `snapshot-property.jr-input` version, that value must match too.
The metric describes the data consumed in this evaluation. A plan fingerprint
cannot establish the correct upstream version or the business correctness
of a filter. Use a full immutable input contract when these are required.
The mechanism assumes a trusted driver and local filesystem. It does not
authenticate a hostile application.

For zero rows, the reader still requires a clean exit and one fresh,
consistent append. Row and data file totals must be known and unchanged,
including when the table already has data. An empty Iceberg append can
omit `added-records`. Its absence alone never indicates zero. Contradictory
file or row deltas, different identity, absent completion or multiple
writes prevent confirmation. A one-row global aggregation on an empty
input is measured as one output row.

An early return, `if not df.isEmpty()`, a write the connector optimizes
away without a snapshot, and a missing write can look identical. They
remain held in this mode. Automatic zero detection does not cover SQL
strings, JVM drivers, remote scripts, custom launcher names, Spark Connect,
streaming or other sinks. It does not change explicit contracts or
the checked PostgreSQL path. With no observation the normal positive
presence check still applies.

For a local reproduction see [the uninstrumented example](../examples/empty_append.py).
The optional integration test uses Spark 4.1.3, Java 17, Iceberg's Spark 4.1
runtime 1.11.0 and a PostgreSQL JDBC driver. Use a disposable local PostgreSQL
database named `postgres` with the current OS user and trusted loopback
access. Point `REMEDIATOR_TEST_DSN` and `JR_TEST_PG_PORT` at that same server,
set `JR_TEST_SPARK_JARS` to the comma-separated local Iceberg and JDBC jar
paths, and run
`JR_LOCAL_SPARK=1 python -m pytest -qs tests/test_verification.py -k local_observed_append`.
This runs serial `local[1]` submissions using a separate schema per case.

### Independent expectations

The optional Python argument `expected_rows` is the independently known
**output** count after filtering and aggregation. Use `expected_rows=0` for
a legitimate empty or completely filtered batch, with a clean exit, one
application ID and unchanged table or verified zero-row append. A positive
expectation and no new rows means `missing output` at observation time. Do
not infer this count from source size or driver logs. If no such count
exists, omit it. An append with positive observed rows can still pass.
Use the stronger contract below for exact results and lost responses.
Keep the declaration immutable and use the checked Airflow retry hook.
An ordinary attempt that failed with uncertain writes is held even if a
later lookup is empty.

## Explicit Iceberg contract

The optional Python `verification` dictionary binds the full expected result.
Use it on every attempt.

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

The entry must read exactly like the one above apart from the names: in particular
`rerun_safe: "no"`. With anything else the submission is held as `unverified`.

A declaration belongs to a DAG task, and the file takes one entry per task. With a fixed
table name as here, a task that gets a new table for each input needs its declaration
reloaded before every run, one run at a time: use [`verify:`](#quick-start) instead.

## Airflow task and driver

With the [cluster policy](airflow.md#cluster-policy-no-dag-changes) in `act` mode, leave
out `retry_policy` and `before_retry` below: the policy attaches both, and the task only
passes `verification=` to `spark_submit.submit`.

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

For explicit Iceberg verification the required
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
  inspections, spreading up to 30 inspections across the window. A matching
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

By default the post-driver reader uses the full contract budget, including
45-second contracts. To release the worker earlier, explicitly set
`REMEDIATOR_ACTIVE_VERIFY_S` (integer 2–120). The smaller of this cap and
`seconds` applies. A cap of 25 on a 45-second contract can miss a commit
or rejection receipt arriving at 30 seconds. Leave the cap unset when
late evidence must count within the original budget.
No background process is left waiting. The attempt stores `active_seconds`
and `review_until` (Unix seconds from the full contract). The latter is an
observation horizon, not retry authority. Use an independent monitor to run
the single read below near that horizon or after a catalog event. The task
can already be held at this point. Measure task return, scheduler decision
and later observation separately.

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
SELECT attempt_id, job_run_id, try_number, state, verification->>'request' AS request,
       verification->>'rc' AS driver_rc, verification->>'result' AS result,
       verification->>'outcome' AS recovery
FROM attempt WHERE verification IS NOT NULL ORDER BY job_run_id, try_number;
```

`original confirmed` means that a failed driver already produced the exact effect.
`retry verified` records a verified replacement with a clean exit. The wrapper
returns normally to the task and never sets Airflow state. Missing, incorrect
or unverifiable output prevents success and override promotion. Raising on a
failed result lets Remediate record the hold and send its normal notification.


From the repository root, run `python -m examples.reconcile_append 123`
with the actual attempt ID and a read-only worker configuration. This returns
the recorded result, the new observation, identity, timestamp and whether
that observation is within the review window. It never writes or clears an
Airflow task. For a full Iceberg contract, a later `complete` means the
original append is exact now. The default presence check is weaker. Keep
both separate from in-window automatic recovery. A pristine read cannot
distinguish loss from delay. `rejection observed` is informational and grants
no permission. Review the gateway and scheduler before any further action.

## Receipt-free PostgreSQL example

Use only a dedicated local ledger for this bounded example. It stores the
**actual result** as one JSONB array in `jr_atomic_batch`. Never put sensitive
records in this demo. The Spark driver must perform pure computation and
write only the wrapper's local result file. No other side effects are
allowed. Use a trusted schema and immutable rows, prohibit updates, deletes,
table replacement and other writer protocols. Assign a stable, globally
namespaced business key per logical input across scheduler runs and restarts.

Use the same Airflow wrapper, sync policy and `before_retry` hook shown
above. Set job-level `external_writes: none` and use this single output.

```yaml
outputs:
  - kind: jdbc_table
    identifier: jr_atomic_batch
    write_mode: append
    rerun_safe: "no"
    write_evidence: "off"
```

For the wrapper, replace the Iceberg contract with the following.

```python
contract = dict(run_key=context["run_id"], target="jr_atomic_batch",
                business_key="orders/day-42", version=manifest["source_snapshot"],
                expected=manifest["expected"], exclusive_final_append=True, seconds=10)
```

The driver prints its unique application ID and writes the computed flat records.

```python
import json, os
print(spark.sparkContext.applicationId, flush=True)
with open(os.environ["JR_RESULT_FILE"], "x") as stream:
    json.dump(records, stream)
```

The wrapper validates a nonempty array up to 4 MiB against the trusted
digest and inserts key, version, request and records together. PostgreSQL
enforces a primary key on the business key and a separate unique request.
On conflict the original row wins. Only equal version and full multiset can
count as an equivalent batch. A changed version for the same key is a
conflict, even if the data happens to match. This path uses a five-second
statement timeout and the normal ledger connection timeout. The common
contract field `seconds` does not bound PostgreSQL or Spark.

A lost acknowledgment can be confirmed by reading the committed row. Only an
uncertain final database call with no visible result and direct completed
History Server evidence of no Spark write can propose a retry
through ordinary judgment, caps, governor and dispatch. The task log must
match the directly collected no-write code at judgment and before dispatch. Uniqueness remains
effective against a delayed original transaction even after the last recheck.
A row appearing before dispatch stops the retry. Reconcile separately.
The sink is not an exactly-once guarantee for general JDBC, Iceberg or any
other effects. The storage example in `examples/atomic_load.py` is exercised
by the isolated concurrency test. It does not schedule jobs.

## Local regression

Use a dedicated disposable PostgreSQL database via `REMEDIATOR_TEST_DSN`,
the test requirements and the supported Airflow SDK. Run
`python -m pytest -q tests/test_verification.py tests/test_write_evidence.py --durations=15`.
The integration tests use a local SQLite Iceberg catalog, a subprocess Python
driver, simulated gateway receipts and simulated History Server and scheduler
responses. The delayed append case includes a real 20-second timer. These
tests do not measure a Spark deployment or establish gateway enforcement.


Run `JR_LONG_TESTS=1 python -m pytest -qs tests/test_verification.py -k live_window`
for real timers, simulated failures and 15/25/45-second contracts. Each row
prints contract, event, active verification, wrapper return, decision and
read-only observation. Times are seconds from submit except active duration.
