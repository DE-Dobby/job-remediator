# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

Classifies why a job failed and decides what to do about it: change the one setting that
matches the cause and re-run, re-run as-is (now or after a delay), or stop and leave it
for a human. A job that does not fail but hangs past its deadline is judged the same
way, from what it was doing, and stopped. Today it handles Spark jobs on Kubernetes
(spark-operator) scheduled by Airflow.

> Experimental. Runs on a local k3d cluster; not run in production yet.

## Why

A batch job fails at 3 a.m. Nobody looks at it until morning. Then someone reads the
driver log, guesses, and doubles the memory. If the guess was wrong, the job fails again;
if it was right, the job now holds more memory than it needs.

Many of these failures have a known cause and a known response, and not all of them are
configuration problems: a commit lost to a concurrent writer only needs a re-run, an
upstream partition that has not landed needs a wait, a missing class needs a person.
This project makes that decision from the evidence the failure leaves behind, and
records every failure and decision so later ones can build on them.

## How it works

```mermaid
flowchart LR
  S["Scheduler<br/>(Airflow)"] <-->|run identity ⇄ settings, decision| AD[adapter]
  AD <--> C["core<br/>judge · overrides · stop"]
  C <--> J["job type<br/>(Spark)"]
  J -->|CR · pods · log · History Server| K["Spark job<br/>(cluster)"]
  C <--> F[("Postgres<br/>ops")]
```

1. **Collect** signals from outside the job: the `SparkApplication` CR, pod exit codes
   (137 vs 52), the driver log, and the Spark History Server.
2. **Classify** the failure into an error type.
3. **Decide** by the rule stored in Postgres for that error type. A rule has one of four
   actions:

   | Action | What happens |
   |---|---|
   | `adjust` | one setting moves one step, then the job re-runs |
   | `retry` | the job re-runs as-is |
   | `retry_after` | the job re-runs as-is after the rule's `delay_s` seconds (plus up to its `jitter_s`, fixed per failure) |
   | `escalate` | no re-run; the failure is marked for a human |

4. **Re-run** through Airflow's `retry_policy`. The next attempt applies every setting
   changed so far, not only the last one. A `retry_after` delay is passed to Airflow as
   that retry's own delay.
5. **Stop** (the decision becomes `escalate`) when the attempts are used up, the setting
   reached its ceiling, the same suggestion comes back, the new value would not fit on
   any node, or the run was already re-run as-is as often as allowed
   (`REMEDIATOR_MAX_ASIS_RETRIES`, default 2, or the rule's `max_retries`). An as-is
   re-run also stops when the failure recurs across runs: earlier runs of the same job
   failed with the same error type, on the same resource where the failure names one,
   `REMEDIATOR_MAX_RECURRENCES` times (default 3) within
   `REMEDIATOR_RECURRENCE_WINDOW_S` (default one day). A cap counted inside one run
   never stops a job whose every scheduled run fails once the same way. A re-run of any
   kind also stops when the job's outputs are declared unsafe to write twice and the
   failed attempt may have written something (see [Re-run safety](#re-run-safety)).
6. **Keep what worked.** When a run succeeds, the settings it changed are marked verified
   and later runs of that job start with them. Settings from a run that stopped are not
   carried over.

Every failure, its evidence, the rule's action and the final decision are stored, so a
change to the classifier can be replayed against past failures (`make reclassify`), and
the failures waiting for a human are one query: `WHERE decision = 'escalate'`
(`make failures` lists them with the reason, and the re-runs refused as unsafe on their
own).

### What is recorded around a decision

The first version of [docs/ontology.md](docs/ontology.md) (section 8) is built. The rules
still decide exactly as above; this records what a later judge needs:

- **Identity.** A job is (scheduler deployment, DAG, task), not its name; a run adds the
  DAG run id and map index; a failure is keyed by the SparkApplication's uid. An attempt
  Airflow gives no run id for is not judged and gets no overrides.
- **One decision per failure.** A decision has an id, is written once, and judging the
  same failure again returns it. The decision, its outcome row and its override are one
  transaction. The next attempt stores the id of the decision it executes and every
  setting it was submitted with.
- **Outcomes** are states: `pending`, then `succeeded`, `failed_same` or `failed_other`;
  `unobserved` when nothing came inside the window (`make outcomes` closes those);
  `not_run` for an escalation. Only the three results are ever counted.
- **Declared write targets** (`config/job_outputs.yaml`, loaded with `make outputs`):
  which tables a job writes and whether a re-run is safe (`yes`, `no`, `unknown`; a job
  that is not listed is `unknown`). The rules read it before any re-run
  ([Re-run safety](#re-run-safety)).
- **`commit_conflict` grouping.** If other jobs that write the same declared target
  failed with a commit conflict in the 10 minutes before, the failures are put in one
  *suspected* incident with a confidence, and only one alert is logged for the group
  (`Decision.incident_id`, `Decision.alert`). The group never changes a decision.
- **Jev in shadow mode.** The candidates are the rule's answer and, for an as-is re-run,
  one delay the rule allows (`remediation_rules.allowed_delays`). Jev scores each
  eligible one ("will the next attempt complete?"); the score is stored with the model,
  prompt and policy version and nothing reads it. It is on only when `JEV_API_KEY` is
  set in the worker's environment (never read from `.env`). What is sent comes from an
  allow-list: error type, signal keys from a fixed vocabulary, the numbers behind the
  classification as ranges, the candidate's own knob, and what the same action did
  before (for this job, for other jobs with this error, in this run) as a count in
  words; no log text, other configuration value or name of a job, table, pod or host.
  A slow, failing or malformed answer is stored as such.

### Three parts

| Part | Knows about | Code |
|---|---|---|
| **Core** | attempts, rules, overrides, stop conditions | `core.py`, `rules.py`, `ledger.py` |
| **Job type** | where a failed job's evidence is and how to classify it | `jobtypes/spark/` |
| **Scheduler adapter** | how the scheduler names a run and asks "retry?" | `adapters/airflow*.py` |

The core identifies an attempt by a `RunIdentity` (scheduler, workflow, task, run id, map
index, attempt; `job` is a label) and offers three calls. An adapter only translates:

```python
settings = core.overrides_for(run)            # before submitting: {target_path: value};
                                              # also records the attempt as submitted
core.record_attempt(run, settings, succeeded) # after the attempt ended
decision = core.judge(run)                    # after a failure: what to do next, and why
```

An attempt the scheduler ended itself, because its deadline passed, is judged with a
reason and then stopped (see [A job that hangs](#a-job-that-hangs)):

```python
decision = core.judge(run, signal="timeout")  # collect from the job as it still runs
core.stop_unit(run)                           # then stop it; a job that ended is kept
```

`decision.action` is one of the four actions above; `decision.retry` is false exactly for
`escalate`, `decision.applied` holds the one changed setting of an `adjust`, and
`decision.delay_s` the wait of a `retry_after`. `decision.decision_id` is the stored
decision.

Spark and Airflow are the only job type and adapter today. Another scheduler needs a new
adapter; another kind of job needs a new job type (`jobtypes.JobType`) plus its own rows
in `error_types` and `remediation_rules`.

## What it handles

Memory and shuffle-shape failures, told apart by weighing exit codes, the failed stage's
shape and the SQL plan. Seven of the twelve reproduction jobs in [`faults/`](faults/) cover
`python_mem` (two modes), `driver`, `jdbc_partition`, `skew_partition`
(`few_partitions`), `heap` (`skew_agg`) and `non_resource`; `jvm_overhead` is the other
outcome of the exit-137 branch and has no job of its own. Three more are the
writers that [reproduce a commit conflict](#reproducing-a-commit-conflict), and two
do not fail at all: they [hang](#reproducing-a-hang).

| Error type | Evidence | Action |
|---|---|---|
| `python_mem` | Python MemoryError, or OOMKilled with a Python operator | `adjust` `pyspark.memory` ↑ or Arrow batch size ↓ |
| `jvm_overhead` | executor OOMKilled (137), no Python in the plan | `adjust` `executor.memoryOverhead` ↑ |
| `driver` | broadcast build failed, `maxResultSize` exceeded | `adjust` `driver.memory` ↑ |
| `driver` | driver container OOMKilled (137) | `adjust` `driver.memoryOverhead` ↑ |
| `jdbc_partition` | failed stage has one task and a JDBC scan | `adjust` JDBC partition count ↑ |
| `skew_partition` | executor exit 52 in a stage reading a shuffle whose partitions are too big: the input per partition is ≥ ¼ of a task's heap, or one partition read 5x the others' bytes | `adjust` `spark.sql.shuffle.partitions` ↑ |
| `heap` | executor exit 52, OutOfMemoryError | `adjust` `executor.memory` ↑ |
| `non_resource` | ANSI error class, `AnalysisException`, … | `escalate` |

Detected by name only, **not reproduced on a cluster** (except `commit_conflict`, see
below). The evidence is an exception class, a Spark error condition or a
Kubernetes pod status field; each name's source is cited next to the type in
[`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql). They are tested after every
memory branch, in this order:

| Error type | Evidence | Action |
|---|---|---|
| `image_pull` | driver (or every executor) waiting with `ImagePullBackOff` / `ErrImagePull` | `escalate` |
| `pod_unschedulable` | driver (or every executor) Pending, `PodScheduled=False` / `Unschedulable` | `escalate` |
| `quota_exceeded` | `exceeded quota` in the CR error message or the driver log | `retry_after` 300s |
| `dependency_missing` | `ClassNotFoundException`, `NoClassDefFoundError`, `NoSuchMethodError`, Python `ModuleNotFoundError` / `ImportError` | `escalate` |
| `data_format` | `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`, `CANNOT_READ_FILE_FOOTER`, `CANNOT_MERGE_SCHEMAS`, `ParquetDecodingException`, Iceberg `NotFoundException` | `escalate` |
| `source_missing` | `PATH_NOT_FOUND`, `FAILED_READ_FILE.FILE_NOT_EXIST`, `FileNotFoundException` on a URI | `retry_after` 600s |
| `commit_state_unknown` | Iceberg `CommitStateUnknownException` | `escalate` (a re-run could commit twice) |
| `pod_evicted` | pod `status.reason=Evicted`, or a `DisruptionTarget` condition (preemption) | `retry` |
| `commit_conflict` | Iceberg `CommitFailedException`, `ValidationException` naming conflicting files | `retry_after` 240–300s |
| `s3_slowdown` | S3A `AWSServiceThrottledException`, `SlowDown`, `Status Code: 503` | `retry_after` 120s |
| `auth_expired` | Iceberg REST `NotAuthorizedException` (401), `ForbiddenException` (403), S3 `ExpiredToken` | `retry`, once |
| `catalog_unavailable` | Iceberg REST `ServiceUnavailableException`, `ServiceFailureException`, `RESTException`, HttpClient connect/timeout | `retry` |
| `network_transient` | `UnknownHostException`, connection reset/refused, socket timeout, and no fetch failure | `retry` |

Six more `adjust` types (`serializer_buffer`, `broadcast_timeout`, `disk_space`,
`s3_throttle`, `shuffle_fetch`, `executor_lost`) come from documented defaults and were
not reproduced either. Whatever matches nothing is `unknown` → `escalate`.

Three more come from the task itself, not from Spark. They are read in an Airflow
task log (see [Spark inside an Airflow task](#spark-inside-an-airflow-task)) and tested
before every Spark branch:

| Error type | Evidence | Action |
|---|---|---|
| `scheduler_api_unreachable` | the task runner's "Could not reach the Execution API server"; the task body never ran | `retry_after` 600s, once |
| `ingest_protection` | `spark-submit` exited `rc=3`: the driver stopped itself for a running ingest | `retry_after` 900s |
| `maintenance_guard` | the task's own guard refused (candidates found > its cap) while every `spark-submit` exited `rc=0` | `escalate` |

`scheduler_api_unreachable` and `maintenance_guard` were read in production task logs;
`ingest_protection` is known from one job's exit codes only and no log of it was seen.

Three belong to a plain Airflow task (job type `airflow_task`, see
[A task that is not a Spark job](#a-task-that-is-not-a-spark-job)). They go by what
Python and Airflow print, and all three were read in production task logs:

| Error type | Evidence | Action |
|---|---|---|
| `permission_denied` | `PermissionError`, `[Errno 13] Permission denied: '<path>'` | `escalate` |
| `service_unreachable` | `ConnectionRefusedError`, `[Errno 111] Connection refused` (also inside urllib's `URLError`) | `retry_after` 300s, twice, then `escalate` |
| `http_read_timeout` | `ReadTimeout`, `Read timed out`, or the task SDK's `API_SERVER_ERROR … 'exception_type': 'ReadTimeout'` | `retry_after` 120s |

Four are for an attempt that timed out while its job was still running (see
[A job that hangs](#a-job-that-hangs)). `hang_no_executors` (executors no node can
hold) and `hang_stuck_stage` were run on the cluster, each with
[a job kept for it](#reproducing-a-hang); `hang_stuck_commit` and
`timeout_unknown` were **not reproduced on a cluster**. The evidence is read from
fields of Kubernetes pods and Spark's REST API and from log lines named in
[`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql).

| Error type | Evidence | Action |
|---|---|---|
| `hang_no_executors` | the driver runs, no executor pod runs or is registered, and executors are Pending, unschedulable or were never created | `retry_after` 300s, once; `escalate` when they wait for an image |
| `hang_stuck_stage` | an active stage has running tasks and none finished for `REMEDIATOR_HANG_IDLE_S` (default 600s) | `retry`, once |
| `hang_stuck_commit` | the driver log ends inside a commit, or a query that writes has every task done and nothing finished for that long | `escalate` (the commit may have happened) |
| `timeout_unknown` | none of these: tasks were still finishing (slow, not hung), the driver was busy outside any stage, it never started, or nothing could be read | `escalate` |

37 error types and 42 rules in total. Rules live in Postgres, not in code:

```sql
UPDATE remediation_rules SET steps = '["512m","1g","2g"]' WHERE error_code = 'heap';
UPDATE remediation_rules SET delay_s = 900 WHERE error_code = 'source_missing';
UPDATE remediation_rules SET action = 'retry_after', delay_s = 300   -- instead of escalate
  WHERE error_code = 'pod_unschedulable';
```

### Re-run safety

`adjust`, `retry` and `retry_after` all run the whole job again. After a failure that
left a partial write that can duplicate rows, so before a rule's re-run goes ahead the
job's declared outputs (`config/job_outputs.yaml`) are read:

| Declared `rerun_safe` | What the rule's re-run becomes |
|---|---|
| `yes` on every output | the re-run, as before |
| `no` on any output | `escalate`, unless the attempt cannot have written anything |
| `unknown`, or the job is not listed | `REMEDIATOR_RERUN_UNKNOWN`: `allow` (default) re-runs as before; any other value treats it like `no` |

"Cannot have written anything" is read from the failed attempt, not from the error type:
the driver pod never started (still Pending: an image that cannot be pulled, a pod that
cannot be scheduled), no driver pod and no Spark application exist at all (the submit was
refused, as `quota_exceeded` at submission is), or the Airflow task runner never started
the task body (`scheduler_api_unreachable`). Such a failure is re-run whatever the
declaration, and the decision's reason says so. A driver that ran, however briefly, is
taken as having possibly written.

`commit_conflict` is not on that list. Iceberg's `CommitFailedException` says the commit
that failed did not land, not that the attempt made no earlier commit (the reproduction
writers commit repeatedly). If your jobs commit once, say so:
`REMEDIATOR_NO_WRITE_ERRORS=commit_conflict` (comma separated, empty by default) takes
the listed error types as write-free for every job.

Every decision stores the safety it saw (`decision.rerun_safe`). A refused re-run also
stores why (`decision.rerun_refused`: `declared_unsafe` or `not_declared_safe`), its
reason starts with `re-run refused:` and names the action the rule wanted, and its
candidate is kept, marked not eligible. `make failures` shows the safety next to each
failure and lists the refused re-runs in a second table. An existing ledger needs
`make ops-db` once more (migration 08 adds the two columns).

The default for `unknown` is `allow` because only the three commit-conflict writers are
declared today: `escalate` would stop every re-run of every other job, including the
nine reproduction jobs that write nothing, until each is declared. With `allow`, a job
is protected from the moment someone declares it `no`, and
`SELECT count(*) FROM decision WHERE rerun_safe = 'unknown' AND action <> 'escalate'`
counts the re-runs that went ahead undeclared.

## A job that hangs

A driver waiting for executors that never schedule, a task stuck on a connection, a
commit that does not return: none of these fails, so nothing asks for a judgment.

1. **The scheduler notices**, because only it knows the deadline. In Airflow that is
   the task's `execution_timeout`, set per job (for the reproduction jobs, `timeout_s`
   in [`faults/jobs.yaml`](faults/jobs.yaml)). Without one, a hung job is not detected.
2. **The adapter says why the attempt ended.** A task that timed out fails with
   `AirflowTaskTimeout`; the retry policy passes that on as
   `core.judge(run, signal="timeout")`, so a timeout is never read as a crash. Airflow
   calls the operator's `on_kill()` right after the timeout and before the policy,
   and the Spark provider's `on_kill()` deletes the SparkApplication; on a timeout
   `RemediatedSparkJob` skips that, so the job is still there to be read.
3. **The job type reads the job while it lives**: its pods (Pending, unschedulable,
   waiting for an image), the driver's own REST API through the API server's pod proxy
   (active stages, their task counts, when a task of each last finished; the History
   Server is asked if the driver does not answer), whether a query that writes is
   running, and whether the driver log ends inside a commit. The attempt is stored as
   a failed one that carries `signal: timeout` and, under `live`, the state it was
   really in.
4. **Rules decide** as for any other type; the cap on as-is re-runs, the cap across
   runs and [re-run safety](#re-run-safety) apply. `hang_stuck_commit` is never re-run and has no candidate a model could
   be asked about.
5. **The job is stopped**, after the failure and its evidence are stored and whatever
   was decided: `core.stop_unit(run)` deletes a SparkApplication that has not ended and
   waits for its pods to go. A re-run never starts next to the attempt it replaces; if
   the job cannot be stopped, the task is failed instead of re-run. The same happens
   after any other judgment that finds the job still alive (a driver that stayed
   Pending until the operator gave up). A job that failed by itself is kept, as before.

To see what a running job would be read as, without stopping or storing anything:

```sh
python -m remediator.cli collect <app-name> --timeout
```

**Run on the cluster** (k3d on one machine, 2026-12-14), with the two jobs kept for it
([Reproducing a hang](#reproducing-a-hang)). `hang_no_executors` asks for a 4g executor
that no node can hold (deadline 150s): judged `hang_no_executors` 2s after the deadline, stopped 2s later,
submitted again 302s after that, timed out again and escalated. `hang_stuck_stage` runs
tasks that sleep forever (deadline 180s, `REMEDIATOR_HANG_IDLE_S=60`): read through the pod
proxy as 0 of 2 tasks done and none finished for 173s, judged `hang_stuck_stage`,
stopped, re-run 17s later, and escalated at the second timeout. Declared
`rerun_safe: "no"`, the same job was escalated at its first timeout
(`declared_unsafe`). `hang_stuck_commit`, `timeout_unknown`, the History Server
fallback, executors waiting for an image and a job that cannot be stopped were not
reproduced; the tests play those with hand-written pods, REST answers and log lines.

## Quick start

Requires Docker (~8 GiB for containers), k3d 5.9+, kubectl, helm and Python 3.13.

```sh
cp .env.example .env
make up                 # k3d cluster, MinIO, Postgres, spark-operator, History Server

python3.13 -m venv .venv
.venv/bin/pip install "apache-airflow[cncf-kubernetes,postgres]==3.3.2" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.13.txt"
.venv/bin/pip install duckdb pytest
make airflow-up         # Airflow UI at http://localhost:8081
make data               # TPC-DS (SF=1) and synthetic source data
```

Trigger one of the failure-reproduction DAGs:

```sh
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_udf_oom_killed
```

Full Airflow setup: [`infra/airflow/README.md`](infra/airflow/README.md). `make help` lists
every target. The cluster context, History Server URL and ops database address default
to the local stack; to point elsewhere, set the `REMEDIATOR_*` variables listed in
[`.env.example`](.env.example).

### Reproducing a commit conflict

`commit_conflict_a`, `_b` and `_c` are one job
([`faults/jobs/iceberg_commit_conflict.py`](faults/jobs/iceberg_commit_conflict.py)) run as
three writers of one Iceberg table, `lake.repro.orders`. Each replaces the same partition
repeatedly for three minutes. The table has `commit.retry.num-retries=0`, so a writer
whose commit lost fails with `CommitFailedException`. The catalog is Iceberg's JDBC
catalog in the `ops` Postgres database; the files are on MinIO. The three declare the
same write target (`config/job_outputs.yaml`), which is what groups their failures.

```sh
make image              # once: the image carries the Iceberg runtime
make ops-db             # once: migration 05
make outputs            # load the declared write targets
. infra/airflow/env.sh
for w in a b c; do .venv/bin/airflow dags trigger spark_commit_conflict_$w; done
make failures           # commit_conflict rows, decision retry_after
```

Trigger the three together: a writer that runs alone never conflicts and completes. The
group is in the `incident` and `incident_member` tables, and one task log has the
`ALERT incident ...` line.

**Run on the cluster** (k3d on one machine, 2026-12-09). All three writers completed, in
about 13 minutes. One completed on its first attempt. The other two failed with
`CommitFailedException` on their first commits, were classified `commit_conflict` and
told to wait (270s and 286s: the rule's 240s plus each failure's jitter); Airflow held
the retries that long. Back together, one of the two lost again, waited again and
completed on its third attempt, the last one a run has. The three failures were one
incident with one `ALERT` line.

The delay has to outlast the writer the commit was lost to. 240s is longer than one run
of these writers (about 200s); with the earlier immediate re-run both losers used up
their three attempts within a minute. The test fixture's log is from an earlier run of
three writers with `spark-submit` in Docker.

### Reproducing a hang

`hang_no_executors` and `hang_stuck_stage` are one job
([`faults/jobs/hang_sleep.py`](faults/jobs/hang_sleep.py)) whose two tasks sleep for a
day. They differ in [`faults/jobs.yaml`](faults/jobs.yaml): the first asks for a 4g
executor, which fits on no 3.5GiB node, so the driver runs and no task ever starts; the
second gets its executors and its tasks never finish. Each has a deadline (`timeout_s`,
150s and 180s), which the DAG sets as the task's `execution_timeout`.

```sh
make ops-db                         # once: the hang types and their rules
export REMEDIATOR_HANG_IDLE_S=60    # before make airflow-up; see below
make airflow-up
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_hang_no_executors
.venv/bin/airflow dags trigger spark_hang_stuck_stage
make failures                       # hang_no_executors: retry_after; hang_stuck_stage: retry
```

`hang_stuck_stage` needs `REMEDIATOR_HANG_IDLE_S` below its deadline in the environment
Airflow runs in: with the default of 600s, 180s without a finished task is not yet
called hung and the job is judged `timeout_unknown`. Each job is re-run once, hangs
again and is escalated, so a run takes two deadlines (plus 300s for
`hang_no_executors`). Only the DAG ends these jobs: `make job JOB=hang_stuck_stage`
has no deadline to judge by, waits for its own `--timeout` and leaves the job running.
What the run on 2026-12-14 did is under [A job that hangs](#a-job-that-hangs).

## Spark inside an Airflow task

Not every Spark job is a SparkApplication. A task can run `spark-submit` itself, in
client mode, against a standalone master: then there is no pod to look at, no History
Server, and the only record of an attempt is its Airflow task log. The Spark job type
reads its evidence from where `REMEDIATOR_SPARK_COLLECTOR` says:

| Value | Evidence |
|---|---|
| `kubernetes` (default) | SparkApplication, pods, driver log, History Server |
| `airflow_log` | the attempt's Airflow task log under `REMEDIATOR_AIRFLOW_LOG_DIR` (`dag_id=…/run_id=…/task_id=…/attempt=N.log`, JSON lines) |

From a task log the collector takes the task's exception, the exit code of each
`spark-submit` (a line `spark-submit <name>: rc=<n> <seconds>s`) and the driver output
the task copied in (lines starting `spark| `), which goes through the same log parser
as a driver pod's log. Pod signals, stage shapes, the SQL plan and the Spark
configuration are not in a task log and stay empty, so the memory branches that weigh
them cannot fire and no `adjust` rule has a current value to step from. Storage paths
(`s3://…`), result rows (`rows=[…]`) and anything shaped like a credential are removed
while collecting, before the evidence is stored.

The log is read from the directory, or over Airflow 3's REST API when the directory
cannot be mounted where the judgment runs: `REMEDIATOR_AIRFLOW_LOG_SOURCE=api` (for
Spark, `REMEDIATOR_SPARK_COLLECTOR=airflow_api` says the same) with
`REMEDIATOR_AIRFLOW_API_URL`. It only sends GET requests: one attempt's log
(`…/taskInstances/{task}/logs/{try}`, following `continuation_token`), the failed task
instances and their tries. Credentials are read from the process environment, never
from `.env`: `REMEDIATOR_AIRFLOW_API_TOKEN` (a bearer token), or
`REMEDIATOR_AIRFLOW_API_USER` and `_PASSWORD`, exchanged once at `POST /auth/token`
because Airflow 3 takes no basic auth on `/api/v2`. A read-only account is enough. A
missing log (404) is "no such attempt", not an error; a timeout
(`REMEDIATOR_AIRFLOW_API_TIMEOUT_S`, default 10) or a refusal ends the judgment with an
error and the scheduler's own retry settings apply. Checked by hand against a local
Airflow 3.3.2; the tests use a fake server.

### A task that is not a Spark job

Job type `airflow_task` judges any other Airflow task from the same task logs:
the exception it failed with and its causes, the task runner's own error when the task
never ran, the last error lines, an exit code if the log states one, and the try
number. Nothing Spark is parsed and there is no setting to move, so its rules only
re-run as-is, re-run later, or escalate. A failure that matches nothing is `unknown` →
`escalate`. The `retry_after` caps count attempts of one run.

Such a failure usually points at something: the file it could not open, the address
that refused it. The job type writes that as a normalized key (`path:/etc/app/creds`,
`endpoint:10.0.0.5:8080`, `service:scheduler_api`), and failures with the same error
type and the same key, in the same Airflow deployment, become one incident, whichever
task or run they came from. This reuses the incident tables with `resource_key` in
place of a declared write target. The first failure alerts on its own; every later one
within `REMEDIATOR_RESOURCE_WINDOW_S` (default one day) of the last joins the incident
and alerts nobody (`Decision.alert` is false). Grouping never changes a decision.

When such a failure is escalated for recurring across runs, the incident remembers which
failure said so (`incident.escalated_failure_id`): that one alerts, and the runs after
it are escalated without a new alert. A recurring failure that names no resource is
grouped by its own job (key `job:<id>`) for the same purpose. So an outage that fails a
task every five minutes is two alerts, when it starts and when re-running is given up,
however long it lasts.

### Recording only

```sh
REMEDIATOR_SPARK_COLLECTOR=airflow_log \
  python -m remediator.cli observe --log-dir /path/to/airflow/logs --dag my_spark_dag --scheduler airflow:prod-a
python -m remediator.cli --job-type airflow_task \
  observe --log-dir /path/to/airflow/logs --dag my_check_dag --dag my_watch_dag --scheduler airflow:prod-a
# the same over the REST API, for attempts started since a time
REMEDIATOR_AIRFLOW_LOG_SOURCE=api REMEDIATOR_AIRFLOW_API_URL=http://airflow:8080 \
  python -m remediator.cli --job-type airflow_task observe --dag my_check_dag --since 2026-01-01T00:00:00Z
```

`observe` (alias `replay`) goes through every failed attempt in the log directory, in
the order they failed, and stores what the rules would have decided: the failure, its
candidates and a decision with `mode = 'observe'`. Then it stops. Nothing is returned
to a scheduler, no row is written to `job_overrides` even for an `adjust`, and no model
is called. It prints one line per failed attempt, says when the scheduler ran a later
attempt although the decision was to stop, and ends with how many alerts and incidents
the failures came to. Run again, it changes nothing. The outcome of
such a decision stays `pending` and closes as `unobserved`: the scheduler's next attempt
was its own, not this decision being executed.

This is **not** the "shadow" in "Jev in shadow mode". There the rule's decision is
returned to the scheduler and followed, and only the model's scores are kept aside.
Here the rule's decision itself is only recorded.

## Attaching without DAG changes

The DAGs in [`dags/spark_jobs.py`](dags/spark_jobs.py) name the remediator themselves:
a `RemediatedSparkJob` with `retry_policy=Remediate(...)`. For DAGs nobody wants to
edit there is an Airflow [cluster policy](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/cluster-policies.html):
Airflow calls its `task_policy(task)` for every task of every DAG it loads, and the
policy gives the tasks it covers a `retry_policy`
([`remediator/adapters/airflow_policy.py`](remediator/adapters/airflow_policy.py)).

**Enable it.** Airflow imports a module named `airflow_local_settings` from its Python
path. The one here is
[`infra/airflow/config/airflow_local_settings.py`](infra/airflow/config/airflow_local_settings.py);
`infra/airflow/env.sh` puts its directory on `PYTHONPATH`, so the local stack already
loads it. On another deployment copy it to `$AIRFLOW_HOME/config/` and make the
`remediator` package importable. Then set the mode where Airflow runs (the DAG
processor and every worker) and restart it:

```sh
export REMEDIATOR_POLICY=observe      # off (default) | observe | act
make airflow-up
```

Loading the file changes nothing: with `REMEDIATOR_POLICY` unset or `off` (or any word
that is not a mode) no task is touched.

**Which tasks.** Turning it on still covers nothing until a DAG or a setting says so:

| Opt in or out | How |
|---|---|
| a DAG, by its owner | tag it `remediator` |
| a DAG, held at recording only | tag it `remediator:observe`, even where the deployment acts |
| DAGs or tasks, with no edit at all | `REMEDIATOR_POLICY_INCLUDE`: comma separated patterns of a `dag_id` or a `dag_id.task_id` (`etl_*`, `*.load`); `*` is every task |
| out, by setting | `REMEDIATOR_POLICY_EXCLUDE`, the same patterns; wins over a tag and an inclusion |
| out, by the DAG's owner | tag it `remediator:off`; wins over everything |

A task that already has a `retry_policy` is never touched, so the DAGs that attach the
remediator themselves run as before. The deployment's mode is the most a task gets: a
tag cannot make a DAG act where the deployment only observes.

**What it changes.** A covered task gets a `retry_policy` and nothing else: its
operator, arguments, `retries`, `retry_delay` and callbacks stay. When an attempt
fails, the policy judges it as job type `airflow_task`
([A task that is not a Spark job](#a-task-that-is-not-a-spark-job)) from the attempt's
own task log, in the worker, before Airflow decides the task's next state:

| Mode | What happens after a failure |
|---|---|
| `observe` | the failure and the decision the rules would have made are stored (`decision.mode = 'observe'`, as [`observe`](#recording-only) stores them); Airflow's own retry settings decide |
| `act` | the decision is followed: `escalate` fails the task without its remaining retries, `retry_after` replaces the task's `retry_delay` for that retry, `retry` re-runs it. A failure no rule knows (`unknown`) is stored and the task keeps its own retries |

A task that cannot be judged keeps Airflow's own retry behaviour in either mode: no run
id, no failure in the task log within `REMEDIATOR_POLICY_LOG_WAIT_S` (default 5), a
ledger that does not answer within `REMEDIATOR_DB_CONNECT_TIMEOUT_S` (default 10), or
any error in the policy. The policy itself never raises, so a DAG always loads. The
task log is read from Airflow's own `[logging] base_log_folder` unless
`REMEDIATOR_AIRFLOW_LOG_DIR` or the REST API source is set.

**What it does not do.**

- It judges every covered task as a plain task, from its task log. A Spark job gets no
  Spark evidence this way (no pods, no stage shapes, no History Server), no setting is
  moved, and a job left running by a timed-out task is not stopped. For that the DAG
  still has to use `RemediatedSparkJob`: applying overrides needs the manifest rendered
  at submit time, which a policy cannot add to someone else's operator.
- In `act` it can only end a task's retries early or change the wait. It cannot add
  attempts, and the remediator's own caps apply on top of the task's `retries`
  (`REMEDIATOR_MAX_TRIES`, default 3: a task with `retries=5` is stopped after its
  third attempt once a rule matched).
- A failure Airflow does not ask a retry policy about is not seen: `AirflowFailException`,
  a sensor's timeout, a task killed from outside, a worker that died.
- The task waits for the judgment: reading its log, a few ledger queries and, in `act`
  with `JEV_API_KEY` set, the shadow scoring. `observe` calls no model.
- A covered task that then succeeds is not reported to the ledger (nothing calls
  `record_attempt`). A later failure closes the earlier decision's outcome as
  `failed_same` or `failed_other`; a success leaves it `pending` until it closes as
  `unobserved`, so these tasks add no `succeeded` to the track record.
- The settings are read when a process starts. Changing them needs a restart of the DAG
  processor and the workers, and both must see the same values: a worker decides from
  its own environment.

[`dags/plain_tasks.py`](dags/plain_tasks.py) has three DAGs that do not mention the
remediator: `plain_refused` (no tag; a refused connection), `plain_denied` (tagged
`remediator`; an unreadable file) and `plain_opted_out` (tagged `remediator:off`; the
same failure). Each task has `retries=2`.

```sh
export REMEDIATOR_POLICY=act REMEDIATOR_POLICY_INCLUDE=plain_refused
make airflow-up
. infra/airflow/env.sh
for d in plain_refused plain_denied plain_opted_out; do .venv/bin/airflow dags trigger $d; done
make failures
```

**Run on the cluster** (k3d on one machine, Airflow 3.3.2 on the host, 2026-12-14),
with these DAGs. With `observe`: `plain_denied` was judged `permission_denied` in each of
its three attempts (the rules would escalate), 0.1s after the failure was logged, and
Airflow ran all three as it would have; `plain_refused` and `plain_opted_out` were not
judged. With `act` and the settings above: `plain_denied` failed after its first attempt;
`plain_refused` was judged `service_unreachable`, re-run after 300s twice (attempts at
04:09:34, 04:14:36 and 04:19:44) and stopped at the third; `plain_opted_out` ran its
three attempts 18s apart, unjudged; `spark_ansi_error`, which attaches the remediator
itself, was judged from its SparkApplication and escalated as before. Not run there: a
mapped task, the REST API as the log source, a ledger that does not answer, a failure
no rule knows, and a success after a re-run; unit tests cover all but the last.

## Tests

```sh
make test
```

The tests need no cluster, no database and no network. They classify stored evidence
(JSON fixtures in the collector's output shape), check the rule and stop logic, and play
whole runs through the core on an in-memory ledger: identity, repeated judgments,
outcomes, grouping, and shadow scoring with a fake Jev, including that no raw text
leaves.

Fixtures: seven are cluster captures, one per reproduction job that fails by itself. Fourteen, for the
types detected by name, are the collector's output over hand-written pod objects and
driver-log text in the cited source's message format. One is the commit-conflict writer:
its log is the real driver log of the Docker run, the rest of it is hand-built. Four are jobs
that hung (`hang_*.json`, `timeout_*.json`): the collector's output over a hand-written
SparkApplication, pods, driver log and REST answers (`tests/test_hang.py`). Thirteen
Airflow task logs (`tests/fixtures/task_logs/`) are hand-written, with made-up tables,
hosts and paths: five for Spark inside a task (two follow failures read in production
logs, two are written from a job's exit codes, one did not fail) and eight for plain
tasks (`plain/`), in the wording Python, requests and the Airflow task SDK print.

The SQL itself (migrations, the decision transaction, the grouping query) is tested only
when `REMEDIATOR_TEST_DSN` points at a Postgres (see `tests/test_ledger_db.py` and
`tests/test_flow_db.py`).

CI (`.github/workflows/test.yml`) runs `make test` twice on every push and pull request
to `main`: once with Airflow installed, so the adapter tests run, and once against a
Postgres 17 with `REMEDIATOR_TEST_DSN` set. It installs `requirements-test.txt`, uses no
secrets and never calls Jev; the tests about the private evaluation set are skipped.

## Roadmap

- [x] Split a scheduler-independent core (collect → classify → rules → stop → history)
      from scheduler adapters
- [ ] More scheduler adapters, such as Dagster, Argo or Prefect (Airflow is the only one)
- [ ] More job types: collectors and levers for other jobs (Kubernetes pods, SQL
      engines, external sources). The plugin boundary exists; Spark is the only plugin
- [x] Attach to Airflow tasks through a cluster policy, with no DAG changes: tasks are
      opted in by a DAG tag or a pattern and judged from their task log, recorded only
      (`observe`) or followed (`act`)
      ([Attaching without DAG changes](#attaching-without-dag-changes))
- [ ] Next for the policy: Spark evidence for a Spark task it covers (find the job a
      foreign operator submitted), and choosing the job type per task
- [ ] Streaming jobs (Spark Structured Streaming, Flink): detect lag before failure and
      restart from the checkpoint
- [ ] Use history further: a value that fixed a job is already kept for its later runs;
      next, learn from fixes of similar jobs
- [x] Hang detection: a job that runs past its Airflow `execution_timeout` is judged
      from the live job (`hang_no_executors`, `hang_stuck_stage`, `hang_stuck_commit`,
      `timeout_unknown`) and stopped before any re-run
      ([A job that hangs](#a-job-that-hangs)). `hang_no_executors` and
      `hang_stuck_stage` were run on the cluster, the other two were not
- [ ] Next for hangs: reproduce the other two types on the cluster (reproduction jobs
      are kept for `hang_no_executors` and `hang_stuck_stage` only) and set
      `REMEDIATOR_HANG_IDLE_S` and the rules from it; a deadline that does not end
      the task (an SLA or Airflow deadline alert, to judge a job that is late but may
      still finish); a lever for a stuck task (speculation) where the output allows it;
      a job left running by a worker that died
- [x] First version of the knowledge graph ([`docs/ontology.md`](docs/ontology.md),
      section 8), as tables in the ledger: job, run and attempt identity, one immutable
      decision per failure with its outcome, declared write targets, `commit_conflict`
      grouping into incidents, and Jev scoring candidates in shadow mode
- [x] Re-run safety on the rule path: a job declared `rerun_safe: "no"` is escalated
      instead of re-run unless the failed attempt never started; undeclared jobs follow
      `REMEDIATOR_RERUN_UNKNOWN`. Run on the cluster for a failed and a hung job
      declared `no`; the "cannot have written" exceptions only in unit tests
- [ ] Re-run safety, next: tell from the evidence whether a job that did start had
      reached its write (no write stage completed, no commit attempted), and use each
      output's `commit_check` to ask the table whether the failed attempt committed
- [ ] Next for the graph: run it on the cluster and against the live Jev API, collect
      outcomes and human labels, then set thresholds from them and open `suggest` mode
      for one error type. Later: lineage read from the jobs instead of declared by hand,
      upstream and infrastructure incidents, `auto` mode
- [ ] Hand failures no rule matches (`unknown`) to a model, suggest-only at first

## Limitations

- Only Spark and Airflow are supported: Spark on Kubernetes (spark-operator) in full;
  Spark run by `spark-submit` inside an Airflow task from its task log only, and only
  by `observe`; plain Airflow tasks from their task logs only, by `observe` or live
  through the [cluster policy](#attaching-without-dag-changes). Only
  `RemediatedSparkJob` submits SparkApplications and applies overrides.
- A resource incident stays inside one Airflow deployment. The recurrence cap counts
  runs of one job: ten jobs failing on one dead service each get their own three
  re-runs before each is escalated.
- Over the REST API, `observe` asks for every failed task instance and then for the
  tries of each: one request per task instance. Use `--dag` and `--since` on a small
  API server.
- The task-log collector knows one job's conventions: the `spark| ` prefix, the
  `rc=<n>` line, exit code 3 and the Korean wording of its candidate-cap guard. Another
  job's task log gives the task's exception and the driver's exceptions, nothing more.
- Batch only. Rows carry `job_kind` (`batch` or `streaming`), but nothing handles
  streaming jobs yet.
- A verified setting stays applied until someone folds it into the job and deletes the
  row from `job_overrides`. There is no expiry and no command for it yet.
- The node-capacity check asks whether a value could ever be scheduled: the container
  (executor, or driver for a `driver.*` setting) against the largest node's allocatable
  memory less `REMEDIATOR_NODE_HEADROOM_MB`. It does not look at what is free now, so a
  value that fits no node at the moment is submitted and waits Pending until other
  pods finish.
- `skew_partition` means the shuffle partitions are too big for a task, and the lever is
  more of them. `few_partitions` reproduces it: 200 even keys, 1.1GB of shuffle, two
  partitions, a 640m heap. On the cluster it failed, was given
  `spark.sql.shuffle.partitions=200` and completed on the second attempt, every time.
  The evidence is the shuffle bytes the earlier stages wrote divided by the failed
  stage's partitions (the tasks that die report nothing of their own), against a
  quarter of the heap one task has; the quarter is a starting value. What several
  unfinished stages are waiting for is not told apart.
- Raising `spark.sql.shuffle.partitions` only goes as far as adaptive execution lets it:
  small partitions are merged back up to 64MB of shuffle bytes (or to as few as the
  cluster has cores, when the whole shuffle is small). `few_partitions` uses data that
  does not compress so that 64MB of shuffle is about 64MB of rows; data that compresses
  well can be merged back into partitions that are again too big.
- A single hot key is not `skew_partition`: all its rows land in one task whatever the
  partition count. `skew_agg` is that case (its hot key is collected into one row): it
  failed 3 of 3 times with 200 partitions at 640m, completed 3 of 3 times with
  `executor.memory=1g`, and is classified `heap` whichever stage dies. There is no
  type or lever of its own for a hot key (adaptive skew-join splitting for joins,
  salting or a two-step aggregation for aggregates); more memory only works while the
  key's rows fit. The `skew_hot_key` mode (one partition 5x the others, rows not wider)
  keeps the partition lever and has no reproduction job; the shipped `skew_agg` fixture
  predates the byte measures and is still classified by task times.
- A driver OOMKill is told from exit 137 on the driver pod. The lever is
  `driver.memoryOverhead`; an unset one is taken as Spark's default. Seen on the cluster
  on a deliberately small driver; the rule's steps are starting values.
- Collection uses `kubectl` and the History Server REST API from where the scheduler
  runs; both must be reachable from there.
- Tested end to end on the cluster only with the twelve reproduction jobs in
  [`faults/`](faults/). The other types
  detected by name (see [What it handles](#what-it-handles)) were never produced on a
  cluster: the names are from source and documentation, the fixtures are hand-written,
  and the delays and retry caps are starting values, not measured ones.
- The error type of a failure detected by name is still chosen from every exception in
  the driver log, not only the one that ended the job. An exception that was logged and
  then recovered from (a commit retried internally, a class probed and not found) can
  label a failure that had another cause; memory signals and deterministic causes are
  tested first to limit this. The recorded `error_class` and `error_text` are the
  exception the driver died with, where the log shows one (the Java exception under
  py4j's wrapper, or `Exception in thread "main"`); otherwise the first exception that
  is not a known consequence.
- The `commit_conflict` delay is sized for the reproduction writers. A real writer's
  run time is not known to the rule; a loser re-run while the other writer is still
  committing loses again and spends an attempt. With three writers the last loser needs
  all three attempts.
- Every re-run is of the whole job. The rules refuse it only for a job somebody declared
  `rerun_safe: "no"`; a job that is not listed is re-run as before unless
  `REMEDIATOR_RERUN_UNKNOWN=escalate`. The declaration is written by hand and nothing
  checks it against what the job does. Run on the cluster (k3d, 2026-12-14): declared
  `no`, `udf_oom_killed` (rule `adjust`) and a hung job (rule `retry`) were escalated as
  `declared_unsafe`; undeclared, the same jobs were re-run. The "cannot have written"
  exceptions were not reproduced there; unit tests cover them.
- "The attempt wrote nothing" is only known when the attempt never started. A job that
  started and failed before its first write (an OOM in the read stage, a missing source)
  is treated as if it had written, so a `no` job is escalated more often than strictly
  needed. An output's `commit_check` is stored and never used. The Kubernetes check
  reads the driver pod's phase and the SparkApplication's application id as the
  hand-written fixtures have them; for a task log it is the task runner's "could not
  reach the Execution API" record only.
- A job with no outputs cannot be declared safe (safe means every listed output says
  `yes`), so under `REMEDIATOR_RERUN_UNKNOWN=escalate` a job that writes nothing is
  escalated too. `REMEDIATOR_NO_WRITE_ERRORS` is one list for all jobs, although whether
  an error type is write-free depends on the job.
- Jev only scores, in shadow mode. No threshold is set and nothing it says is acted on.
  Its scores were compared with outcomes on a small set only: 73 labeled pairs from the
  owner's ledger (42 ran, 31 are labeled from other runs of the same job), all from the
  ten reproduction jobs that fail (none from the two that hang). The set is kept privately and is not in this repository:
  `python -m remediator.jev_eval build` makes one from your own ledger, and
  `REMEDIATOR_JEV_EVAL` says where it is (default `private/jev_eval.json`, a folder git
  ignores); without it `replay` stops and the tests that read it are skipped. On the jobs held out from choosing the
  prompt the AUC was 0.89 (0.83 on the pairs that ran); in one cluster run after that,
  the 8 re-runs that completed scored 0.64 on average and the 4 that failed 0.27. Most
  of the separation comes from the track record: a change with no record scores near
  the middle, and the commit-conflict delays are not told apart. A
  failure waits for up to two Jev calls (`REMEDIATOR_JEV_TIMEOUT_S`, default 3s each)
  before the retry decision is returned.
- Grouping is for `commit_conflict` only, between jobs whose write targets were declared
  by hand; nothing reads lineage. The 10-minute window, the confidence (1 − 1/members)
  and the 120s alternative delay are placeholders. The "alert" is a log line; where it
  should go is not decided.
- Outcomes: `cancelled` is never set (a cleared run is not detected), no job has an
  output check, and the 6h observation window is a placeholder. Airflow try numbers are
  assumed to keep counting after a clear (`generation` stays 0).
- Migration 05 stops writing `runs` (`attempt` replaces it) and no longer applies
  overrides stored before it: they are keyed by job name, which does not say which job.
- Nothing expires the stored Jev contexts, candidates, signals or raw evidence.
- Every re-run of any kind spends one of the attempts (`REMEDIATOR_MAX_TRIES`, default 3,
  which is also the Airflow task's `retries + 1`). A `retry_after` delay postpones an
  attempt; it does not add one.
- A hung job is detected only through the task's `execution_timeout`; a job without
  one hangs unnoticed, and a deadline that should only warn (an SLA) is not handled.
  Two of the four hang types, `hang_stuck_commit` and `timeout_unknown`, were never
  produced on a cluster, and of `hang_no_executors` only the case of executors that fit
  no node was (see [A job that hangs](#a-job-that-hangs)). What "hung" means is one number,
  `REMEDIATOR_HANG_IDLE_S`: no task of an active stage finished for that long. It is a
  placeholder; a stage whose tasks each take longer than that is read as stuck.
- The live picture needs the driver's REST API (`spark.ui.enabled`, the default) and
  `get` on `pods/proxy` for whoever runs `kubectl`; otherwise the History Server is
  asked, which knows a running application only if its event log can be read in
  progress. With neither, a timeout is `timeout_unknown` unless the pods or the driver
  log already say why. At most five active stages are read in detail, each with its
  whole task list.
- A stuck commit is told from log lines of Iceberg's `SparkWrite` and Spark's file and
  V2 writers, within the last 4000 driver log lines. Another writer's commit, or a
  commit whose lines were logged earlier than that, is not recognised and falls to
  `timeout_unknown`. Stopping the job does not say whether the commit happened.
- Between the timeout and the judgment the job is kept alive on purpose. If the worker
  dies in between, or dies at any other time, the job stays running and the next
  attempt is submitted next to it: the safety net only picks up units that failed.
- `hang_stuck_stage` is re-run as-is once. A stage held by a skewed partition hangs the
  same way again and costs a second deadline before it is escalated.
- A Pending or `ImagePullBackOff` pod is judged only once the scheduler gives up on the
  task. It is then deleted after the judgment, so it no longer stays queued;
  `pod_unschedulable` still escalates, because whether waiting helps is not known.
- `escalate` marks the failure in the ledger (`failures.decision`) and fails the task
  with the reason. Notifying someone is left to the scheduler's own alerting.

## Project structure

```
remediator/
  core.py         RunIdentity, judge, overrides_for, record_attempt, stop_unit, observe,
                  stop conditions, the re-run safety gate
  rules.py        rule engine: adjust (one lever, one step), retry, retry_after, escalate
  candidates.py   the concrete actions a failure could be answered with
  shadow.py       what is sent to Jev (allow-list), scoring, thresholds
  jev.py          Jev client (typesafe.ai)
  jev_eval.py     labeled (failure, candidate) pairs from the ledger; replay and AUC
                  (the set itself is private: REMEDIATOR_JEV_EVAL)
  ledger.py       all SQL: identity, failures, decisions, outcomes, overrides, incidents
  config.py       settings from the environment
  cli.py          collect / classify / reclassify / judge / declare-outputs / outcomes /
                  observe (record only)
  jobtypes/       job-type boundary; spark/ = collector (Kubernetes; also reads and stops
                  a job that is still running), airflow_log (task log), classifier, patterns (failure signatures by name), signals
                  (fixed vocabulary), capacity check; airflow_task/ = a task that is
                  not a Spark job; tasklog.py = reading Airflow task logs
                  (directory or airflow_api.py, the REST API)
  adapters/       scheduler adapters; airflow.py, airflow_spark.py, airflow_policy.py
                  (the cluster policy: attaches to tasks with no DAG change)
config/         declared write targets of jobs
docs/           ontology.md: the design; its first version is what is built
dags/           Airflow DAGs — one per job; plain_tasks.py for the cluster policy
tests/          unit tests and fixtures
infra/          cluster, manifests, SQL schema, migrations and seed, Airflow setup
images/spark/   Spark image
faults/         failure-reproduction jobs and their settings
data/           source data generation (DuckDB)
```

## Versions

| Component | Version |
|---|---|
| Spark | 4.1.4 |
| Iceberg (commit-conflict jobs only) | 1.12.0 (`iceberg-spark-runtime-4.1_2.13`) |
| Airflow | 3.3.2 |
| apache-airflow-providers-cncf-kubernetes | 10.22.0 |
| kubeflow spark-operator | chart 2.5.2 |
| k3s / k3d | v1.34.12-k3s1 / 5.9.0 |
| PostgreSQL | 18 (cluster) / 16.15 (Airflow metadata) |
| Python | 3.13.13 |

## License

[Apache License 2.0](LICENSE)
