# Failure types

55 error types and 67 rules. Each type has a rule in Postgres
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
| `python_mem` | Python MemoryError, or OOMKilled with a Python operator | `adjust` `pyspark.memory` ↑ or executor overhead ↑ or Arrow batch size ↓ |
| `jvm_overhead` | executor OOMKilled (137), no Python in the plan | `adjust` `executor.memoryOverhead` ↑ |
| `driver` | broadcast build failed, `maxResultSize` exceeded | `adjust` result size limit ↑ or broadcast threshold ↓ before `driver.memory` ↑ |
| `driver` | driver container OOMKilled (137) | `adjust` `driver.memoryOverhead` ↑ |
| `jdbc_partition` | failed stage has one task and a JDBC scan | `adjust` JDBC partition count ↑ |
| `skew_partition` | executor exit 52 in a stage reading a shuffle whose partitions are too big: the input per partition is ≥ ¼ of a task's heap, or one partition read 5x the others' bytes | `adjust` `spark.sql.shuffle.partitions` ↑ once, then executor heap ↑ (heap first for a hot key) |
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

### A common small-team setup

Job type `airflow_task` too, added for the tasks that sit around Spark in
[a common setup](small-team-setup.md): checks, monitors, SSH, HTTP calls, databases,
object storage and an Iceberg REST catalog. All `by_name`, and all tested against 73 task
logs written the way those tools word their errors
([`tests/small_team/samples.py`](../tests/small_team/samples.py)). The mode is the second
part of the code.

| Error type (mode) | Evidence | Action |
|---|---|---|
| `http_rate_limited` | status 429, `Too Many Requests` | `retry_after` 120s, three times, then `escalate` |
| `http_server_error` | status 500, 502, 503, 504 (Airflow's `HttpHook` "503:Service Unavailable", `requests` and `urllib` wording) | `retry_after` 120s, twice, then `escalate` |
| `http_client_error` | any other 4xx (not 401, 403, 408, 429) | `escalate`: the same request gives the same answer |
| `auth_rejected` (`http_401`, `ssh_auth`, `db_auth`, `storage_credentials`) | 401, SSH "Authentication failed", "password authentication failed", `InvalidAccessKeyId`, `SignatureDoesNotMatch` | `escalate` |
| `permission_denied` (`forbidden`, `db_privilege`, `storage_denied`) | 403, "permission denied for table", `AccessDenied` | `escalate` |
| `service_unreachable` (`ssh_connect`, `connect_timeout`, `storage_endpoint`) | SSH "Connection refused", "Unable to connect to port", connect timeouts, S3 "Could not connect to the endpoint URL" | `retry_after` 300s, twice, then `escalate` |
| `db_unavailable` (`connection_refused`, `starting_up`, `too_many_connections`, `connect_timeout`) | "could not connect to server", "the database system is starting up", "too many connections" | `retry_after` 120s, three times, then `escalate` |
| `db_conflict` | deadlock detected, serialization failure, lock wait timeout | `retry_after` 30s, twice, then `escalate` |
| `connection_lost` (`db_lost`) | "server closed the connection unexpectedly", "Lost connection to MySQL server" | `escalate` |
| `s3_slowdown` (`throttled_503`) | `SlowDown`, "Please reduce your request rate", S3 503 | `retry_after` 120s |
| `auth_expired` (`storage_token_expired`, and a REST catalog's expired token) | `ExpiredToken`, `AuthorizationExpiredError`, "token has expired" | `retry`, once (a new attempt gets a new token; a second refusal is a permission) |
| `commit_conflict` | `CommitFailedException`, "branch main has changed", "Requirement failed" | `retry_after` 240s (+ up to 60s) |
| `source_missing` (`db_object`, `object_missing`) | `NoSuchTableError`, `NoSuchKey`, `NoSuchBucket`, "relation ... does not exist" | `escalate` |
| `dependency_missing` | `ModuleNotFoundError`, `ImportError`, "No module named" | `escalate`: no re-run installs a package |
| `remote_command_failed` (`remote_exit`, `ssh_error`, `remote_missing_command`, `remote_killed`, `remote_timeout`) | exit status 1 to 255 of a remote command: 255 is ssh's own, 126 and 127 a command that is not there, 137, 139 and 143 a killed one, "SSH command timed out" | `escalate` |
| `validation_failed` | data-check phrases: "Test failed", "Results:", "quality check failed" | `escalate`, never re-run |
| `freshness_not_met` | lag and freshness phrases | `retry_after` 900s, twice |

A BashOperator or a subprocess failure ("Command ... returned non-zero exit status") is
read together with the last 30 lines the command printed, so the SSH or database error
inside it is found.

### A task killed by `execution_timeout`

A task that ends with `AirflowTaskTimeout` is told apart by what it printed before it was
killed (`REMEDIATOR_HANG_IDLE_S`, default 600s):

| Error type (mode) | Evidence | Action |
|---|---|---|
| `timeout_hung` (`silent`) | its output stopped at least that long before the kill | `retry_after` 300s, once; then `escalate` |
| `timeout_slow` (`progressing`) | it was still printing: the deadline is too short, not the task stuck | `escalate`: the same deadline ends the same way |
| `task_timeout` (`deadline`) | it printed nothing at all, or the timeout is a sensor's | `escalate` |

For a Spark task, the signs are the executors and the stages, see [hangs](hangs.md#a-spark-submit-that-hit-its-deadline).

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
