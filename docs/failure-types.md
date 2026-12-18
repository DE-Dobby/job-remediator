# Failure types

48 error types and 53 rules. Each type has a rule in Postgres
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
| [Plain tasks, by wording](#plain-tasks-told-apart-by-wording) | 5 | no |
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
| `heap` | the condition `AGGREGATE_OUT_OF_MEMORY`, `POINTER_ARRAY_OUT_OF_MEMORY` or `CANNOT_LOAD_STATE_STORE.HDFS_STORE_PROVIDER_OUT_OF_MEMORY` **and** the JVM's own words (`Java heap space`, `GC overhead limit exceeded`) in the log. Without them the name does not say heap or native/container memory: the type is `unknown` (mode `oom_condition_unspecified`) | `adjust` `executor.memory` ↑ with the words; otherwise `escalate`. A container kill (137) is read first and is `jvm_overhead` |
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
| `data_format` | `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`, `CANNOT_READ_FILE_FOOTER`, `CANNOT_MERGE_SCHEMAS`, `ParquetDecodingException`, the `MALFORMED_*` and `PARQUET_TYPE_*` conditions (Iceberg `NotFoundException` is no longer read: a missing file does not show a corrupt one) | `escalate` |
| `source_missing` | `PATH_NOT_FOUND`, `LOAD_DATA_PATH_NOT_EXISTS`, `FAILED_READ_FILE.FILE_NOT_EXIST`, `FileNotFoundException` on a URI | `escalate` (was `retry_after` 600s: a typo looks the same as a late upstream; set the rule back with an `UPDATE` where waiting is right) |
| `commit_state_unknown` | Iceberg `CommitStateUnknownException` | `escalate` (a re-run could commit twice) |
| `pod_evicted` | pod `status.reason=Evicted`, or a `DisruptionTarget` condition (preemption) | `retry_after` 120s (was `retry`: node pressure may persist) |
| `commit_conflict` | Iceberg `CommitFailedException`, `ValidationException` naming conflicting files | `retry_after` 240–300s |
| `s3_slowdown` | S3A `AWSServiceThrottledException`, `SlowDown`, `Status Code: 503` | `retry_after` 120s |
| `auth_expired` | S3 `ExpiredToken` / "The provided token has expired", PyIceberg `AuthorizationExpiredError` (419) | `retry`, once |
| `catalog_unavailable` | Iceberg REST `ServiceUnavailableException`, `ServiceFailureException`, HttpClient connect/timeout (the bare `RESTException` is no longer read: it also stands for 405/406 and a response lost in a commit) | `retry` |
| `network_transient` | `java.net.ConnectException` (connection refused), Hadoop `ConnectTimeoutException`, and no fetch failure | `retry` |
| `connection_lost` | a connection that broke after it was made, or timed out: `SocketTimeoutException`, "Connection reset", Python `ConnectionResetError`, `BrokenPipeError`, `ConnectionError`, `TimeoutError` | `escalate` (the other side may have acted; a re-run of a write can write twice) |
| `host_unreachable` | `UnknownHostException`, `NoRouteToHostException` | `escalate` (S3A fails these at once: a name or a route to fix) |
| `node_lost` | YARN "Container released on a *lost* node" | `escalate` (the old process may still be writing) |
| `auth_rejected` | Iceberg REST `NotAuthorizedException` (401), PyIceberg `UnauthorizedError` | `escalate` (401 also means wrong credentials) |
| `permission_denied` (REST) | Iceberg REST `ForbiddenException` (403), PyIceberg `ForbiddenError`, S3A `AccessDeniedException` | `escalate` |
| `catalog_throttled` | PyIceberg `TooManyRequestsError` (429: refused before it ran) | `retry_after` 120s, twice |
| `hdfs_safemode` | `SafeModeException` | `retry_after` 300s, twice |

A fetch failure is `shuffle_fetch` only when the transfer itself failed ("Failed to
connect to", "Connection reset by peer"), and an executor loss is `executor_lost` only
with a heartbeat timeout: a lost block or a bare `ExecutorLostFailure` is not helped by a
larger `maxRetries` or `network.timeout`. `INVALID_EXECUTOR_MEMORY` and
`INVALID_DRIVER_MEMORY` (their own text names the setting) are `heap` and `driver`.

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

## Plain tasks told apart by wording

Also job type `airflow_task`, tested after the three above. They are **not reproduced**
(`by_name`): no cluster ran them and none was read in a production log. The evidence is a
closed vocabulary of exception class names and phrases (`VOCABULARY` in
[`remediator/jobtypes/airflow_task/__init__.py`](../remediator/jobtypes/airflow_task/__init__.py)),
matched in the exception the task failed with and its causes, never in the log's other
lines. A task that words its failure otherwise is `unknown`, as before. They are tested in
this order:

| Error type | Evidence | Action |
|---|---|---|
| `upstream_failure_reported` | an exception that names an upstream task or DAG and says it failed (`UpstreamFailed`, "Upstream task(s) failed: [...]") | `escalate`, and no alert of its own |
| `freshness_not_met` | `FreshnessError`, `StaleDataError`, "data is stale", "lag exceeds", "latest partition is older" | `retry_after` 900s, twice, then `escalate` |
| `validation_failed` | `ValidationError`, `DataQualityError`, "The following tests have failed", "validation failed" | `escalate`: the data does not change by checking again |
| `remote_command_failed` | an SSH operator's "exit status = N", or a subprocess error running `ssh` with a non-zero status (mode `ssh_error` for 255, ssh's own error, else `remote_exit`) | `escalate` |
| `task_timeout` | `AirflowTaskTimeout`, `AirflowSensorTimeout`, `TimeoutExpired`, "Timeout, PID", "Sensor has timed out" | `escalate`: the same deadline ends the same way |

- **A reporter is not an incident.** `upstream_failure_reported` names the task that failed
  (`upstream:<dag>.<task>`); reporters of one task are grouped by that key, and none of
  them alerts: the failure it names alerts where it happened. The decision's reason says
  which task. The link is that key, not a reference to the upstream failure's own row: a
  failure the remediator did not see (the DAG is not covered) leaves no alert at all.
- **Re-run safety applies as everywhere.** A freshness monitor reads and writes nothing,
  but nothing here knows that: a task not declared safe is held like any other. List the
  monitors in `config/job_outputs.yaml`, or `freshness_not_met` in
  `REMEDIATOR_NO_WRITE_ERRORS`, to let the wait happen
  ([rerun-safety.md](rerun-safety.md#the-default-is-to-hold)).
- A timeout the scheduler ends (`execution_timeout`) is passed to the policy as a timeout
  signal; a sensor's own timeout is `AirflowFailException` territory that the retry hook is
  not asked about ([what the policy does not do](airflow.md#what-it-does-not-do)), so it is
  seen by `observe`, not live.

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
