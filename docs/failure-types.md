# Failure types

37 error types and 42 rules. Each type has a rule in Postgres
([how the rules decide](how-it-works.md#from-failure-to-decision)); whatever matches
nothing is `unknown` → `escalate`. The source of every name the classifier looks for is
cited next to its type in [`infra/sql/02-ops-seed.sql`](../infra/sql/02-ops-seed.sql).

The groups below are tested in this order: task-level types, then memory and shuffle
shape, then the types detected by name. Hang types apply only to an attempt that timed
out.

| Group | Types | Reproduced on a cluster |
|---|---|---|
| [Memory and shuffle shape](#memory-and-shuffle-shape) | 7 | yes, except `jvm_overhead` |
| [Detected by name](#detected-by-name) | 13 | `commit_conflict` only |
| [Other `adjust` types](#other-adjust-types) | 6 | no |
| [From the task around Spark](#from-the-task-around-spark) | 3 | no (two read in production logs) |
| [Plain Airflow tasks](#plain-airflow-tasks) | 3 | yes, two of three (all read in production logs) |
| [Hangs](#hangs) | 4 | two of four |

## Memory and shuffle shape

Told apart by weighing exit codes, the failed stage's shape and the SQL plan. Seven of
the twelve [reproduction jobs](reproduction-jobs.md) cover `python_mem` (two modes),
`driver`, `jdbc_partition`, `skew_partition` (`few_partitions`), `heap` (`skew_agg`) and
`non_resource`; `jvm_overhead` is the other outcome of the exit-137 branch and has no
job of its own.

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

What these levers cannot do (hot keys, adaptive execution merging partitions back) is in
[limitations](limitations.md#skew-and-memory).

## Detected by name

**Not reproduced on a cluster**, except `commit_conflict`
([reproduction](reproduction-jobs.md#commit-conflict)). The evidence is an exception
class, a Spark error condition or a Kubernetes pod status field. They are tested after
every memory branch, in this order:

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

## Other `adjust` types

Six more `adjust` types come from documented defaults and were not reproduced either:
`serializer_buffer`, `broadcast_timeout`, `disk_space`, `s3_throttle`, `shuffle_fetch`,
`executor_lost`.

## From the task around Spark

These come from the task itself, not from Spark. They are read in an Airflow task log
([Spark inside an Airflow task](airflow.md#spark-inside-an-airflow-task)) and tested
before every Spark branch:

| Error type | Evidence | Action |
|---|---|---|
| `scheduler_api_unreachable` | the task runner's "Could not reach the Execution API server"; the task body never ran | `retry_after` 600s, once |
| `ingest_protection` | `spark-submit` exited `rc=3`: the driver stopped itself for a running ingest | `retry_after` 900s |
| `maintenance_guard` | the task's own guard refused (candidates found > its cap) while every `spark-submit` exited `rc=0` | `escalate` |

`scheduler_api_unreachable` and `maintenance_guard` were read in production task logs;
`ingest_protection` is known from one job's exit codes only and no log of it was seen.

## Plain Airflow tasks

Job type `airflow_task`
([a task that is not a Spark job](airflow.md#a-task-that-is-not-a-spark-job)). These go
by what Python and Airflow print, and all three were read in production task logs:

| Error type | Evidence | Action |
|---|---|---|
| `permission_denied` | `PermissionError`, `[Errno 13] Permission denied: '<path>'` | `escalate` |
| `service_unreachable` | `ConnectionRefusedError`, `[Errno 111] Connection refused` (also inside urllib's `URLError`) | `retry_after` 300s, twice, then `escalate` |
| `http_read_timeout` | `ReadTimeout`, `Read timed out`, or the task SDK's `API_SERVER_ERROR … 'exception_type': 'ReadTimeout'` | `retry_after` 120s |

## Hangs

For an attempt that timed out while its job was still running ([hangs](hangs.md)).
`hang_no_executors` (executors no node can hold) and `hang_stuck_stage` were run on the
cluster, each with [a job kept for it](reproduction-jobs.md#hang); `hang_stuck_commit`
and `timeout_unknown` were **not reproduced on a cluster**. The evidence is read from
fields of Kubernetes pods and Spark's REST API and from log lines named in the seed
file.

| Error type | Evidence | Action |
|---|---|---|
| `hang_no_executors` | the driver runs, no executor pod runs or is registered, and executors are Pending, unschedulable or were never created | `retry_after` 300s, once; `escalate` when they wait for an image |
| `hang_stuck_stage` | an active stage has running tasks and none finished for `REMEDIATOR_HANG_IDLE_S` (default 600s) | `retry`, once |
| `hang_stuck_commit` | the driver log ends inside a commit, or a query that writes has every task done and nothing finished for that long | `escalate` (the commit may have happened) |
| `timeout_unknown` | none of these: tasks were still finishing (slow, not hung), the driver was busy outside any stage, it never started, or nothing could be read | `escalate` |
