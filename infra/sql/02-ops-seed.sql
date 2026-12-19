-- Seed data. detect_summary mirrors the classifier's branch conditions; the steps reach
-- the values that actually recovered the reproduction jobs.
-- Run after all migrations. Rules carry an action kind (a rule without one is adjust) and a fixed or a
-- relative step, error types a provenance and as-is rules their allowed delays.

INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  ('heap',           'JVM heap exhausted',
   'OutOfMemoryError: Java heap space (executor exit 52), in a stage with shuffle input',
   true),
  ('jvm_overhead',   'container memory outside the JVM exhausted',
   'executor pod OOMKilled (exit 137) with no Python operator in the failed SQL plan',
   true),
  ('python_mem',     'Python process memory exhausted',
   'PythonException ... MemoryError in the driver log, or OOMKilled with MapInPandas / ArrowEvalPython in the plan',
   true),
  ('skew_partition', 'skewed partition',
   'executor exit 52 in a stage that reads a shuffle whose partitions are too big: the shuffle input per partition is a quarter of the heap one task has, or one partition read 5x the bytes of the median other one with spill; not when that partition''s rows are wider rather than more',
   true),
  ('jdbc_partition', 'unpartitioned JDBC read',
   'failed stage has one task and no shuffle read: the source was read without splitting',
   true),
  ('driver',         'driver memory exhausted',
   'driver log shows a failed broadcast hash relation build, or spark.driver.maxResultSize exceeded; or the driver container was OOMKilled (exit 137)',
   true),
  ('non_resource',   'failure unrelated to resources',
   'an ANSI error class (DIVIDE_BY_ZERO, CAST_INVALID_INPUT, ...) with no memory signal',
   false),
  ('unknown',        'not classified',
   'no signal matched',
   false)
ON CONFLICT (error_code) DO NOTHING;

-- One rule per lever. Conditions are evaluated from the lowest priority up.
-- A lever moves in one of two ways (rules.py):
--   steps    fixed values; the last one is the ceiling. For a setting whose useful
--            values are few and known.
--   step_by  a step relative to the value the job runs with, so a job of any size has a
--            next step: {"factor": 1.5} or {"add": N}, rounded up to `round`, never
--            under `at_least`, and never past `max_factor` times the job's original
--            value or the absolute `ceiling`.
-- Either way a value past the largest node's capacity stops the retries: the pod would
-- stay Pending forever.
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default) VALUES
  -- skew_agg: 640m failed, 1g held. 640m x 2 = 1280m. A step of 2 reaches the 4x cap in two
  -- steps, which is what three attempts allow (1.5 needs four; docs/config-validation.md).
  ('heap', 1, NULL,
   'executor.memory', 'up', NULL,
   '{"factor": 2, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL),

  -- driver_broadcast: 1g failed, 1536m held. Priority 3: priority 1 is the result size limit
  -- and 2 the broadcast threshold, below.
  ('driver', 3, NULL,
   'driver.memory', 'up', NULL,
   '{"factor": 2, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL),

  -- mode container_sigkill: the kernel killed the driver's container, so the memory
  -- was outside its heap and more heap would not help. An unset memoryOverhead is taken
  -- as Spark's default (max(384m, factor x driver memory)), so the step is a real raise.
  -- Seen on the commit-conflict writers: a 512m driver with 256m or 512m of overhead
  -- was killed, 768m held. at_least takes 256m to 512m first, as the fixed steps did.
  ('driver', 0, 'mode:container_sigkill',
   'driver.memoryOverhead', 'up', NULL,
   '{"factor": 1.5, "round": "128m", "at_least": "512m", "max_factor": 4, "ceiling": "16g"}',
   NULL),

  -- mode arrow_alloc is the JVM off-heap running out, so raising pyspark.memory (a
  -- limit on the Python process) does nothing. The batch has to shrink.
  ('python_mem', 0, 'mode:arrow_alloc',
   'conf.spark.sql.execution.arrow.maxBytesPerBatch', 'down',
   '["1g","256m","64m","16m"]', NULL, '64m'),

  -- When a job declares pyspark.memory, its RLIMIT_AS bound first, so raise that.
  -- udf_pyspark_memory: 256m failed, 512m held; doubling gives 256m, 512m, 1g.
  ('python_mem', 1, 'conf_set:spark.executor.pyspark.memory',
   'conf.spark.executor.pyspark.memory', 'up', NULL,
   '{"factor": 2, "round": "128m", "max_factor": 4, "ceiling": "16g"}', NULL),

  -- priorities 2 and 3, below: a declared Arrow batch cap, then the overhead.
  -- Otherwise shrink the Arrow batch. Lowering maxRecordsPerBatch alone has no effect:
  -- in Spark 4.1 the byte cap decides the batch size.
  ('python_mem', 4, NULL,
   'conf.spark.sql.execution.arrow.maxBytesPerBatch', 'down',
   '["1g","256m","64m","16m"]', NULL, '64m'),

  -- Splitting a JDBC read is a DataFrameReader option inside the job's code, not a
  -- Spark setting, so this lever only applies when the job declares it reads
  -- JDBC_NUM_PARTITIONS. Setting it on a job that does not would do nothing.
  ('jdbc_partition', 1, 'env_set:JDBC_NUM_PARTITIONS',
   'env.JDBC_NUM_PARTITIONS', 'up', '["1","4","8","16"]', NULL, '1'),

  -- An unset memoryOverhead is taken as Spark's default where the job type knows it,
  -- else as Spark's floor of 384m. Not reproduced on a cluster; starting values.
  ('jvm_overhead', 1, NULL,
   'executor.memoryOverhead', 'up', NULL,
   '{"factor": 2, "round": "128m", "max_factor": 8, "ceiling": "16g"}', '384m'),

  -- few_partitions: 2 failed, 200 held. A job far under Spark's default of 200 goes
  -- there in one step; from 200 on the count doubles.
  -- Once the count was moved and the failure came back, more partitions are not the lever
  -- (a hot key stays in one partition): priority 3 raises the executor heap. Priority 1,
  -- below, goes to the heap at once when the first failure already shows a hot key.
  ('skew_partition', 2, 'not_moved:conf.spark.sql.shuffle.partitions',
   'conf.spark.sql.shuffle.partitions', 'up', NULL,
   '{"factor": 2, "at_least": "200", "max_factor": 8, "ceiling": "20000"}', '200'),
  ('skew_partition', 3, NULL,
   'executor.memory', 'up', NULL,
   '{"factor": 2, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL)
ON CONFLICT (error_code, priority) DO NOTHING;

-- Rules that fall to the next lever when theirs has no step left (rules.py, fall_through).
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default,
   fall_through) VALUES
  -- A failed broadcast build, when the job declares the broadcast threshold (so broadcasting
  -- the table was the threshold's decision, not a hint's): stop broadcasting before giving
  -- the driver more memory. At -1 (or when the job hints the broadcast) memory is next.
  ('driver', 2, 'mode:broadcast_build&conf_set:spark.sql.autoBroadcastJoinThreshold',
   'conf.spark.sql.autoBroadcastJoinThreshold', 'down',
   '["104857600","10485760","-1"]', NULL, '10485760', true),
  -- python_mem, container killed: a job that declares its Arrow batch cap gets the cap
  -- lowered; one that does not has the overhead raised (the Python process lives there)
  ('python_mem', 2, 'mode:container_sigkill&conf_set:spark.sql.execution.arrow.maxBytesPerBatch',
   'conf.spark.sql.execution.arrow.maxBytesPerBatch', 'down',
   '["1g","256m","64m","16m"]', NULL, '64m', true)
ON CONFLICT (error_code, priority) DO NOTHING;
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default) VALUES
  ('python_mem', 3, 'mode:container_sigkill',
   'executor.memoryOverhead', 'up', NULL,
   '{"factor": 2, "round": "128m", "max_factor": 8, "ceiling": "16g"}', '384m')
ON CONFLICT (error_code, priority) DO NOTHING;


-- ------------------------------------------------------------------
-- Failures commonly seen in practice. The defaults below are from the official docs.
--   Spark configuration.html      : network.timeout 120s, shuffle.io.maxRetries 3,
--                                   kryoserializer.buffer.max 64m
--   Spark sql-performance-tuning  : autoBroadcastJoinThreshold 10485760(10MB),
--                                   broadcastTimeout 300, shuffle.partitions 200
--   Hadoop 3.4.1 hadoop-aws       : fs.s3a.connection.maximum 500
-- ------------------------------------------------------------------
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  ('serializer_buffer', 'Kryo serialization buffer exceeded',
   'Kryo serialization failed: Buffer overflow in the driver log', true),
  ('broadcast_timeout', 'broadcast wait timed out',
   'Could not execute broadcast in N secs in the driver log', true),
  ('disk_space',        'local disk full',
   'No space left on device in the driver log: shuffle and spill filled the local disk', true),
  ('s3_throttle',       'S3 connection pool exhausted',
   'Timeout waiting for connection from pool in the driver log', true),
  ('shuffle_fetch',     'shuffle fetch failed',
   'FetchFailedException, and only when there is no memory signal', true),
  ('executor_lost',     'executor stopped responding',
   'Executor heartbeat timed out: a GC pause or network delay', true)
ON CONFLICT (error_code) DO NOTHING;

-- These keep fixed steps, except the partition count of disk_space.
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default) VALUES
  -- The Kryo buffer must stay within int range (2GB), so this stops at 512m
  ('serializer_buffer', 1, NULL,
   'conf.spark.kryoserializer.buffer.max', 'up', '["64m","128m","256m","512m"]', NULL, '64m'),

  -- A broadcast that does not finish in time usually means the table is too large, so
  -- disabling the broadcast comes before waiting longer (-1 disables it).
  ('broadcast_timeout', 1, NULL,
   'conf.spark.sql.autoBroadcastJoinThreshold', 'down',
   '["10485760","2097152","-1"]', NULL, '10485760'),
  ('broadcast_timeout', 2, NULL,
   'conf.spark.sql.broadcastTimeout', 'up', '["300","600","1200"]', NULL, '300'),

  -- Smaller shuffle and spill per task lowers local disk usage
  ('disk_space', 1, NULL,
   'conf.spark.sql.shuffle.partitions', 'up', NULL,
   '{"factor": 2, "at_least": "200", "max_factor": 8, "ceiling": "20000"}', '200'),

  ('s3_throttle', 1, NULL,
   'conf.spark.hadoop.fs.s3a.connection.maximum', 'up', '["500","1000","2000"]', NULL, '500'),

  ('shuffle_fetch', 1, NULL,
   'conf.spark.shuffle.io.maxRetries', 'up', '["3","6","10"]', NULL, '3'),

  ('executor_lost', 1, NULL,
   'conf.spark.network.timeout', 'up', '["120s","300s","600s"]', NULL, '120s')
ON CONFLICT (error_code, priority) DO NOTHING;


-- ------------------------------------------------------------------
-- Rules that are not a setting change.
-- ------------------------------------------------------------------
-- Stated as rules rather than left to retryable=false, so that "this goes to a human"
-- is a decision someone can read and change here.
INSERT INTO remediation_rules (error_code, priority, action) VALUES
  ('non_resource', 1, 'escalate'),
  ('unknown',      1, 'escalate')
ON CONFLICT (error_code, priority) DO NOTHING;


-- ------------------------------------------------------------------
-- Failures that are not a configuration problem. Detection is by name: the exception
-- class, Spark error condition or Kubernetes status field cited on each row
-- (jobtypes/spark/patterns.py and classifier.py). None of these was reproduced on a
-- cluster; the names are from the sources below.
--   Spark 4.1      common/utils/src/main/resources/error/error-conditions.json
--   Iceberg 1.x    org.apache.iceberg.exceptions.*, org.apache.iceberg.rest.ErrorHandlers
--   Hadoop 3.4     hadoop-aws "Troubleshooting" and "Retrying and recovery" docs,
--                  org.apache.hadoop.fs.s3a.S3AUtils.translateException
--   Kubernetes     Pod status fields: "Pod Lifecycle", "Images", "Node-pressure Eviction",
--                  "Resource Quotas", "Pod disruption conditions"
-- retryable=false marks the types whose rule is escalate.
-- ------------------------------------------------------------------
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  -- Iceberg: org.apache.iceberg.exceptions.CommitFailedException ("Commit failed: ...",
  -- "Cannot commit: stale table metadata"); ValidationException from the conflict
  -- checks of MergingSnapshotProducer ("Found conflicting files ...")
  ('commit_conflict',      'Iceberg commit lost to a concurrent writer',
   'CommitFailedException, or ValidationException naming conflicting files, in the driver log',
   true),
  -- Iceberg: org.apache.iceberg.exceptions.CommitStateUnknownException. Its own message
  -- says "Retrying an already successful operation will result in duplicate records".
  ('commit_state_unknown', 'Iceberg commit outcome unknown',
   'CommitStateUnknownException in the driver log: the commit may or may not have happened',
   false),
  -- Hadoop S3A: org.apache.hadoop.fs.s3a.AWSServiceThrottledException, which
  -- translateException raises for S3 503 "SlowDown: Please reduce your request rate"
  ('s3_slowdown',          'S3 throttled the requests',
   'AWSServiceThrottledException, SlowDown or Status Code: 503 in the driver log',
   true),
  -- Iceberg REST (Polaris): ErrorHandlers maps HTTP 401 to NotAuthorizedException and
  -- 403 to ForbiddenException. AWS S3/STS error code ExpiredToken for vended credentials.
  ('auth_expired',         'catalog or storage credentials expired',
   'NotAuthorizedException (401), ForbiddenException (403) or ExpiredToken in the driver log',
   true),
  -- Iceberg REST: ErrorHandlers maps 503 to ServiceUnavailableException and other 5xx to
  -- ServiceFailureException; HTTPClient wraps I/O errors in RESTException ("Error
  -- occurred while processing <METHOD> request"). Apache HttpClient 5:
  -- org.apache.hc.client5.http.HttpHostConnectException, ConnectTimeoutException.
  ('catalog_unavailable',  'REST catalog did not answer',
   'ServiceUnavailableException, ServiceFailureException, RESTException or an Apache HttpClient connect/timeout error in the driver log',
   true),
  -- JDK: java.net.UnknownHostException, java.net.ConnectException ("Connection
  -- refused"), java.net.SocketException ("Connection reset"),
  -- java.net.SocketTimeoutException, java.net.NoRouteToHostException
  ('network_transient',    'network error',
   'UnknownHostException, connection reset or refused, or a socket timeout, with no fetch failure or heartbeat timeout',
   true),
  -- Spark: error conditions PATH_NOT_FOUND ("Path does not exist: <path>") and
  -- FAILED_READ_FILE.FILE_NOT_EXIST. Hadoop: java.io.FileNotFoundException on a URI
  -- (S3A: "No such file or directory: s3a://..."), mapred InvalidInputException
  -- ("Input path does not exist").
  ('source_missing',       'input path or partition is not there',
   'PATH_NOT_FOUND, FAILED_READ_FILE.FILE_NOT_EXIST, or FileNotFoundException on a URI in the driver log',
   true),
  -- Spark: error conditions FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH,
  -- FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER, CANNOT_MERGE_SCHEMAS,
  -- INCOMPATIBLE_DATA_FOR_TABLE, MALFORMED_RECORD_IN_PARSING; class
  -- SchemaColumnConvertNotSupportedException. Parquet: ParquetDecodingException,
  -- "... is not a Parquet file". Iceberg: exceptions.NotFoundException (a data file the
  -- table metadata points at is gone).
  ('data_format',          'schema mismatch or unreadable file',
   'a Spark read/schema error condition, ParquetDecodingException or Iceberg NotFoundException in the driver log',
   false),
  -- JDK: java.lang.ClassNotFoundException, NoClassDefFoundError, and the LinkageErrors
  -- NoSuchMethodError, NoSuchFieldError, AbstractMethodError,
  -- IncompatibleClassChangeError, UnsupportedClassVersionError. Spark: error condition
  -- DATA_SOURCE_NOT_FOUND. Python: ModuleNotFoundError, ImportError (builtins).
  ('dependency_missing',   'missing or incompatible class or module',
   'ClassNotFoundException, NoSuchMethodError and its kin, or a Python ImportError in the driver log',
   false),
  -- Kubernetes: container state.waiting.reason ImagePullBackOff / ErrImagePull /
  -- InvalidImageName ("Images" doc)
  ('image_pull',           'container image cannot be pulled',
   'the driver pod, or every executor pod, is waiting with ImagePullBackOff or ErrImagePull',
   false),
  -- Kubernetes: Pod condition PodScheduled=False with reason Unschedulable; the
  -- scheduler''s message reads "0/N nodes are available: N Insufficient memory."
  ('pod_unschedulable',    'pod does not fit on any node',
   'the driver pod, or every executor pod, is Pending with PodScheduled=False / Unschedulable',
   false),
  -- Kubernetes: the API server''s 403 on pod creation, "pods \"x\" is forbidden: exceeded
  -- quota: <name>, requested: ..., used: ..., limited: ..." ("Resource Quotas" doc). It
  -- reaches the SparkApplication errorMessage (driver) or the driver log (executors).
  ('quota_exceeded',       'namespace resource quota exceeded',
   '"exceeded quota" in the SparkApplication error message or the driver log',
   true),
  -- Kubernetes: Pod status.reason Evicted ("Node-pressure Eviction"), or condition
  -- DisruptionTarget=True with reason PreemptionByScheduler, TerminationByKubelet,
  -- EvictionByEvictionAPI or DeletionByTaintManager ("Pod disruption conditions")
  ('pod_evicted',          'pod evicted or preempted',
   'a driver or executor pod has status.reason Evicted or a DisruptionTarget condition, and no memory or deterministic signal',
   true)
ON CONFLICT (error_code) DO NOTHING;

-- delay_s and max_retries are starting values, not measured ones.
INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  -- The re-run reads the table's new state, but only once the writer it lost to is
  -- done: re-run at once it loses to the same writer again (seen on the cluster: three
  -- attempts lost in a minute against a writer that committed for three). 240s is longer
  -- than one run of the reproduction writers (about 200s); jitter_s is set below.
  ('commit_conflict',      1, 'retry_after', 240,  NULL),
  -- A re-run could commit the same data twice. Someone has to look at the table first.
  ('commit_state_unknown', 1, 'escalate',    NULL, NULL),
  -- S3 asks for a lower request rate; going again at once is the opposite.
  ('s3_slowdown',          1, 'retry_after', 120,  NULL),
  -- A new attempt is a new driver with a new token. Once: if the fresh token is refused
  -- too, it is a permission, not an expiry.
  ('auth_expired',         1, 'retry',       NULL, 1),
  ('catalog_unavailable',  1, 'retry',       NULL, NULL),
  ('network_transient',    1, 'retry',       NULL, NULL),
  -- The path may be late (an upstream job has not finished writing) or wrong (a typo, a
  -- stale cache, a replaced source): the error text does not say which, so a human looks.
  -- Whether to wait is known only from the upstream run (graph Q2), and the graph never
  -- turns an escalation into a re-run (docs/ontology.md, 6.6).
  ('source_missing',       1, 'escalate',    NULL, NULL),
  ('data_format',          1, 'escalate',    NULL, NULL),
  ('dependency_missing',   1, 'escalate',    NULL, NULL),
  -- The kubelet already retried the pull with back-off before this was collected.
  ('image_pull',           1, 'escalate',    NULL, NULL),
  -- The pod fits no node as things are. The Airflow adapter deletes the job that is
  -- still Pending once it is judged, so a re-run would not queue behind it; whether
  -- waiting helps depends on the cluster, so this stays a human's until someone says.
  ('pod_unschedulable',    1, 'escalate',    NULL, NULL),
  -- Quota frees up when other jobs in the namespace finish.
  ('quota_exceeded',       1, 'retry_after', 300,  NULL),
  -- Node pressure that evicted the pod may still be there, and the old process may still
  -- be writing: wait before the re-run (the re-run safety check still applies).
  ('pod_evicted',          1, 'retry_after', 120,  NULL)
ON CONFLICT (error_code, priority) DO NOTHING;

-- Failures an Airflow task log shows about the task itself (the airflow_log collector).
-- The first and the last were read in production task logs; ingest_protection is known
-- from the job's exit code contract only, no log of it has been seen.
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  -- A table maintenance task (orphan file removal): the dry run found more candidates
  -- than the task's cap and the task raised its own error asking for a manual check. Both
  -- attempts of the run found the same number: the files do not go away by waiting.
  ('maintenance_guard',         'the job''s own safety guard refused to go on',
   'the task failed with its guard''s message (candidates found > cap) while every spark-submit exited rc=0',
   false),
  -- The same job's driver: exit code 3 when it stops because the ingest
  -- it must not disturb is not idle. Nothing was changed; the ingest becomes idle again.
  ('ingest_protection',         'stopped to protect a running ingest',
   'spark-submit exited rc=3',
   true),
  -- Airflow task SDK: "Could not reach the Execution API server" (connection refused)
  -- before the task body ran. Nothing was submitted, so a re-run repeats nothing.
  ('scheduler_api_unreachable', 'the task runner could not reach the scheduler',
   'the task log ends with the task runner''s "Could not reach the Execution API server" and the task body never ran',
   true)
ON CONFLICT (error_code) DO NOTHING;

-- delay_s values are starting values, not measured ones.
INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  -- A re-run runs the same dry run (about five minutes of Spark) to refuse again.
  ('maintenance_guard',         1, 'escalate',    NULL, NULL),
  -- The task already waited for the ingest before it gave up; wait longer than that.
  ('ingest_protection',         1, 'retry_after', 900,  NULL),
  -- Once: the one case on record was still down an hour later, so a second wait is
  -- not likely to help either.
  ('scheduler_api_unreachable', 1, 'retry_after', 600,  1)
ON CONFLICT (error_code, priority) DO NOTHING;

-- Failures of a plain Airflow task (job type airflow_task), told apart by what Python
-- and Airflow print. All three were read in production task logs.
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  -- Python: OSError with errno 13 (EACCES) is raised as PermissionError and printed
  -- "[Errno 13] Permission denied: '<path>'". The file's owner or mode has to change;
  -- the next attempt opens the same file as the same user.
  ('permission_denied',   'access to a file was refused',
   'PermissionError, or "[Errno 13] Permission denied", in the exception the task failed with',
   false),
  -- Python: errno 111 (ECONNREFUSED) is raised as ConnectionRefusedError, "[Errno 111]
  -- Connection refused"; urllib wraps it as URLError "<urlopen error [Errno 111]
  -- Connection refused>". Nothing listens at the address: the service is down or
  -- restarting.
  ('service_unreachable', 'a service the task calls refused the connection',
   'ConnectionRefusedError, or "[Errno 111] Connection refused", in the exception the task failed with',
   true),
  -- requests / httpx / urllib3: ReadTimeout, "Read timed out". Airflow task SDK: its
  -- client's timeout reaches the task as AirflowRuntimeError "API_SERVER_ERROR:
  -- {... 'message': 'timed out', 'exception_type': 'ReadTimeout'}".
  ('http_read_timeout',   'a request was not answered in time',
   'ReadTimeout or "Read timed out" in the exception the task failed with, the Airflow API server''s included',
   true)
ON CONFLICT (error_code) DO NOTHING;

-- delay_s and max_retries are starting values, not measured ones.
INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  ('permission_denied',   1, 'escalate',    NULL, NULL),
  -- A restart takes minutes. After two waits it is an outage, and a human's.
  ('service_unreachable', 1, 'retry_after', 300,  2),
  ('http_read_timeout',   1, 'retry_after', 120,  NULL)
ON CONFLICT (error_code, priority) DO NOTHING;

-- More failures of a plain Airflow task, told apart by the vocabulary a task's exception
-- uses: the names of common exception classes and the phrases the common operators and
-- checks raise. None of them was produced on a cluster or read in a production log:
-- the wording is from the cited sources and from the way such tasks are usually written,
-- so a task that words its failure otherwise is `unknown`, as before.
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  -- A task that only reports that something upstream failed (a trigger_rule
  -- all_failed / one_failed notifier, or a check of the upstream task instances) raises
  -- "upstream ... failed". It did nothing that could fail by itself: its own re-run
  -- changes nothing, and the failure it names is judged where it happened.
  ('upstream_failure_reported', 'the task only reports an upstream failure',
   'an exception that names an upstream task or DAG and says it failed (UpstreamFailed, "upstream task(s) failed")',
   false),
  -- A freshness or lag monitor: the data it watches is older, or further behind, than
  -- its bound. Waiting is what helps; the producer may still be running.
  ('freshness_not_met', 'a data freshness or lag monitor is not met',
   'an exception whose class or message says the data is stale, not fresh, or lags beyond a threshold (FreshnessError, "data is stale", "lag exceeds")',
   true),
  -- A data validation or quality check found bad data (Airflow SQLCheckOperator: "The
  -- following tests have failed", Great Expectations, Soda, dbt tests). The data does
  -- not change by running the check again.
  ('validation_failed', 'a data validation check failed',
   'an exception whose class or message says a data quality or validation check failed (ValidationError, DataQualityError, "The following tests have failed", "validation failed")',
   false),
  -- Airflow SSHOperator: AirflowException "SSH operator error: exit status = N"; a
  -- subprocess running ssh: CalledProcessError "returned non-zero exit status N". 255
  -- is ssh's own error (connection, authentication); anything else is the remote
  -- command's. What the remote command did is not known here.
  ('remote_command_failed', 'a remote (SSH) command exited with a non-zero status',
   'an exception that says an SSH operator or an ssh command exited with a non-zero status ("SSH operator error: exit status", "ssh ... returned non-zero exit status")',
   false),
  -- Airflow: AirflowTaskTimeout "Timeout, PID: <n>" when execution_timeout passes;
  -- AirflowSensorTimeout "Sensor has timed out"; subprocess.TimeoutExpired.
  ('task_timeout', 'the task ran past its deadline',
   'AirflowTaskTimeout, AirflowSensorTimeout, subprocess TimeoutExpired, or "Timeout, PID" in the exception the task failed with',
   false)
ON CONFLICT (error_code) DO NOTHING;

-- Nothing to wait for, or nothing a re-run changes, except a freshness monitor: the
-- producer may be late. A starting value, not a measured one.
INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  ('upstream_failure_reported', 1, 'escalate',    NULL, NULL),
  ('freshness_not_met',         1, 'retry_after', 900,  2),
  ('validation_failed',         1, 'escalate',    NULL, NULL),
  ('remote_command_failed',     1, 'escalate',    NULL, NULL),
  ('task_timeout',              1, 'escalate',    NULL, NULL)
ON CONFLICT (error_code, priority) DO NOTHING;

-- A job that did not fail: the scheduler's deadline passed (Airflow execution_timeout)
-- while it was still running. Classified from the job as it was then: its pods, the
-- driver's REST API (active stages and their tasks) and the driver log. The names come
-- from the cited sources. hang_no_executors (unschedulable executors) and
-- hang_stuck_stage were then run on a cluster; hang_stuck_commit and timeout_unknown
-- were not.
INSERT INTO error_types (error_code, name, detect_summary, retryable) VALUES
  -- Kubernetes: executor pods in phase Pending, PodScheduled=False / Unschedulable or
  -- a waiting image; Spark REST API: /applications/<id>/executors lists the driver only
  ('hang_no_executors', 'the driver waits for executors that never come',
   'timed out while running: the driver runs, no executor pod runs or is registered, and executors are Pending, unschedulable or were never created',
   true),
  -- Spark REST API: /applications/<id>/stages (status ACTIVE, numActiveTasks,
  -- numCompleteTasks) and /stages/<id>/<attempt>?details=true (task status, launchTime,
  -- duration)
  ('hang_stuck_stage',  'a stage with running tasks stopped moving',
   'timed out while running: an active stage has running tasks and none of its tasks finished for REMEDIATOR_HANG_IDLE_S seconds',
   true),
  -- Iceberg SparkWrite logs "Committing <op> with N new data files to table <t>" and
  -- then "Committed in <n> ms"; Spark FileFormatWriter "Start to commit write Job
  -- <uuid>." and then "Write Job <uuid> committed."; WriteToDataSourceV2Exec "... is
  -- committing." and then "... committed.". A start with no end is a commit under way.
  -- Whether it happened is not known, as with commit_state_unknown.
  ('hang_stuck_commit', 'the job hung while committing its output',
   'timed out while running: the driver log ends inside a commit, or a query that writes is running with every task done and nothing finished for REMEDIATOR_HANG_IDLE_S seconds',
   false),
  ('timeout_unknown',   'timed out for no reason the live job shows',
   'timed out while running and none of the above: tasks were still finishing (slow, not hung), the driver was busy outside any stage, it never started, or nothing could be read from it',
   false)
ON CONFLICT (error_code) DO NOTHING;

-- delay_s and max_retries are starting values, not measured ones. Every re-run here
-- costs a whole deadline before it is known to have failed again, so each is tried once.
INSERT INTO remediation_rules
  (error_code, priority, condition, action, delay_s, max_retries) VALUES
  -- The kubelet already retried the pull with back-off for the whole deadline.
  ('hang_no_executors', 1, 'mode:executor_image', 'escalate', NULL, NULL),
  -- Spark Standalone: the executor asks for more memory or cores than the largest worker
  -- has ("Initial job has not accepted any resources" for ever). Waiting never fits it.
  ('hang_no_executors', 0, 'mode:standalone_too_large', 'escalate', NULL, NULL),
  -- The stuck job is deleted before the re-run, so its Pending executors leave the
  -- queue. Capacity frees up when other jobs finish; once.
  ('hang_no_executors', 2, NULL, 'retry_after', 300, 1),
  -- A task stuck on one node or one connection usually runs through on a new attempt;
  -- a skewed one hangs again, and then it is a human's. Once.
  ('hang_stuck_stage',  1, NULL, 'retry', NULL, 1),
  -- The commit may have happened: a re-run could write the data twice. Someone has to
  -- look at the table first. The stuck job is still stopped, so it cannot commit later.
  ('hang_stuck_commit', 1, NULL, 'escalate', NULL, NULL),
  -- Slow, not hung, or not known: the same job with the same deadline ends the same way.
  ('timeout_unknown',   1, NULL, 'escalate', NULL, NULL)
ON CONFLICT (error_code, priority) DO NOTHING;


-- A common small-team setup (docs/small-team-setup.md): plain tasks that call SSH hosts,
-- HTTP services, databases and object storage from Python, and the deadline of a task.
-- The wording each is told by is in remediator/jobtypes/airflow_task/__init__.py (lists of phrases there); it comes from the libraries' own messages and is cited below.
-- None of these was produced on a cluster: they are `by_name`, like the other plain types.
-- Three existing types are reused with a new failure_mode, not new types: auth_rejected
-- (ssh_auth, db_auth, http_401, storage_credentials), service_unreachable (ssh_connect,
-- connect_timeout, storage_endpoint), s3_slowdown (Python's boto3 SlowDown), and
-- remote_command_failed (the remote exit status says which kind).
INSERT INTO error_types (error_code, name, detect_summary, retryable, provenance, job_type) VALUES
  -- RFC 6585 status 429. requests: "429 Client Error: Too Many Requests for url";
  -- Airflow HttpHook.check_response: AirflowException("429:Too Many Requests"). Refused
  -- before it ran, so waiting is right; the service's Retry-After is not read.
  ('http_rate_limited', 'a service asked for a lower request rate (HTTP 429)',
   'an HTTP 429 in the exception the task failed with (requests, Airflow HTTP hook, aiohttp, httpx)',
   true, 'by_name', 'airflow_task'),
  -- RFC 9110 statuses 500, 502, 503, 504. The same wording as above. A 500 may be the
  -- service's bug, so the rule waits twice and then hands it over.
  ('http_server_error', 'a service answered with a server error (HTTP 5xx)',
   'an HTTP 500, 502, 503 or 504 in the exception the task failed with',
   true, 'by_name', 'airflow_task'),
  -- RFC 9110 4xx other than 401, 403, 408, 429: the request is wrong (400, 404, 409, 422).
  -- Sending it again gives the same answer.
  ('http_client_error', 'a service refused the request as wrong (HTTP 4xx)',
   'an HTTP 400, 404, 405, 409, 410 or 422 in the exception the task failed with',
   false, 'by_name', 'airflow_task'),
  -- libpq / psycopg2: "the database system is starting up", "sorry, too many clients
  -- already", "connection to server at ... failed"; MySQL 2002, 2003 and 1040
  -- ("Can't connect to MySQL server", "Too many connections"). Nothing was sent.
  ('db_unavailable', 'a database did not accept the connection',
   'psycopg2 OperationalError "connection to server ... failed", "the database system is starting up", "too many clients", or MySQL "Can''t connect to MySQL server" / "Too many connections"',
   true, 'by_name', 'airflow_task'),
  -- PostgreSQL SQLSTATE 40P01 deadlock_detected and 40001 serialization_failure; MySQL
  -- 1213 and 1205. The database rolled the transaction back to resolve the conflict.
  ('db_conflict', 'a database aborted the transaction to resolve a conflict',
   'PostgreSQL "deadlock detected" / "could not serialize access", MySQL "Deadlock found when trying to get lock" / "Lock wait timeout exceeded"',
   true, 'by_name', 'airflow_task'),
  -- Airflow's execution_timeout ends a task with AirflowTaskTimeout. Told by the task's
  -- own log: printed nothing for REMEDIATOR_HANG_IDLE_S before the deadline, or still printing.
  ('timeout_hung', 'the task ran past its deadline and had stopped printing',
   'AirflowTaskTimeout and nothing printed for REMEDIATOR_HANG_IDLE_S seconds before the deadline; for spark-submit, no task finished for that long',
   true, 'by_name', 'airflow_task'),
  ('timeout_slow', 'the task ran past its deadline and was still working',
   'AirflowTaskTimeout and output (for spark-submit, a finished task) within REMEDIATOR_HANG_IDLE_S seconds of the deadline',
   false, 'by_name', 'airflow_task')
ON CONFLICT (error_code) DO NOTHING;

INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  ('http_rate_limited', 1, 'retry_after', 120, 3),
  ('http_server_error', 1, 'retry_after', 120, 2),
  ('http_client_error', 1, 'escalate',    NULL, NULL),
  -- The connection was refused before anything was sent. A database restart takes minutes.
  ('db_unavailable',    1, 'retry_after', 120, 3),
  -- The transaction left no change; a second try meets another interleaving.
  ('db_conflict',       1, 'retry_after', 30,  2),
  -- Stuck for a whole idle window: a stuck connection or node usually runs through on a
  -- new attempt. Once; every re-run costs a whole deadline.
  ('timeout_hung',      1, 'retry_after', 300, 1),
  -- Still working: the same deadline ends it the same way. Raise execution_timeout.
  ('timeout_slow',      1, 'escalate',    NULL, NULL)
ON CONFLICT (error_code, priority) DO NOTHING;

UPDATE error_types SET job_type = 'airflow_task'
WHERE error_code IN ('permission_denied', 'service_unreachable', 'http_read_timeout',
                     'upstream_failure_reported', 'freshness_not_met', 'validation_failed',
                     'remote_command_failed', 'task_timeout')
  AND job_type <> 'airflow_task';

-- The types whose rule was checked on a reproduction job (faults/jobs). Every other
-- type is known by name only, from the cited source.
UPDATE error_types SET provenance = 'reproduced'
WHERE error_code IN ('heap', 'jvm_overhead', 'python_mem', 'skew_partition',
                     'jdbc_partition', 'driver', 'non_resource')
  AND provenance <> 'reproduced';

-- A delay the commit_conflict rule allows instead of its own. It only makes a second
-- candidate for shadow scoring; 120 is a placeholder, not a measured value.
UPDATE remediation_rules SET allowed_delays = '[120]'
WHERE error_code = 'commit_conflict' AND priority = 1 AND allowed_delays IS NULL;

-- Writers that lost a commit together wait 240..300s, not all exactly 240.
UPDATE remediation_rules SET jitter_s = 60
WHERE error_code = 'commit_conflict' AND priority = 1 AND action = 'retry_after'
  AND jitter_s IS NULL;

-- Jitter for the evicted pods' wait, so a node's pods do not all come back at once.
UPDATE remediation_rules SET jitter_s = 60
WHERE error_code = 'pod_evicted' AND priority = 1 AND action = 'retry_after'
  AND jitter_s IS NULL;

-- Conservative kinds added by the cross-review of the exception catalog
-- (docs/evaluation.md): names that were read as 'retry' although the request may have
-- landed, or the credentials may simply be wrong. Each is recognised, and each is a
-- human's, except the two whose second try is known to be a different one.
INSERT INTO error_types (error_code, name, detect_summary, retryable, provenance) VALUES
  -- A connection broke after it was made (Python ConnectionResetError, BrokenPipeError,
  -- ConnectionAbortedError, TimeoutError; java.net.SocketTimeoutException, "Connection
  -- reset"): the other side may have done what was asked. Retrying a write can write twice.
  ('connection_lost',     'a connection broke or timed out after it was made',
   'ConnectionResetError, ConnectionAbortedError, BrokenPipeError, ConnectionError, TimeoutError, SocketTimeoutException or "Connection reset"',
   false, 'by_name'),
  -- Iceberg REST: a 401 is also what wrong credentials get; refreshing is the token
  -- library's job and is not visible in the logs. 403 is permission_denied.
  ('auth_rejected',       'the service rejected the credentials',
   'NotAuthorizedException or NotAuthorizedError / UnauthorizedError (HTTP 401) in the log',
   false, 'by_name'),
  -- YARN: "Container released on a *lost* node" (ContainerExitStatus.ABORTED); Kubernetes:
  -- NodeNotReady, NodeLost. The node is gone from the cluster's view, and the old process
  -- may still be running and writing on it: a human checks that it is gone first.
  ('node_lost',           'the node the work ran on was lost',
   '"Container released on a *lost* node" in the log',
   false, 'by_name'),
  -- java.net.UnknownHostException, NoRouteToHostException. Hadoop's S3A treats both as
  -- fail-fast: a name or a route to fix, not a moment to wait out.
  ('host_unreachable',    'a host name does not resolve or has no route',
   'UnknownHostException or NoRouteToHostException in the log',
   false, 'by_name'),
  -- PyIceberg: TooManyRequestsError (HTTP 429). The request was refused before it ran.
  ('catalog_throttled',   'the REST catalog asked for a lower request rate',
   'TooManyRequestsError (HTTP 429) in the task log',
   true, 'by_name'),
  -- HDFS: org.apache.hadoop.hdfs.server.namenode.SafeModeException; the name node is
  -- read-only until enough blocks are reported.
  ('hdfs_safemode',       'the HDFS name node is in safe mode',
   'SafeModeException in the log',
   true, 'by_name')
ON CONFLICT (error_code) DO NOTHING;

INSERT INTO remediation_rules (error_code, priority, action, delay_s, max_retries) VALUES
  ('connection_lost',     1, 'escalate',    NULL, NULL),
  ('node_lost',           1, 'escalate',    NULL, NULL),
  ('host_unreachable',    1, 'escalate',    NULL, NULL),
  ('auth_rejected',       1, 'escalate',    NULL, NULL),
  ('catalog_throttled',   1, 'retry_after', 120,  2),
  ('hdfs_safemode',       1, 'retry_after', 300,  2)
ON CONFLICT (error_code, priority) DO NOTHING;

-- Added by the config-validation work (docs/config-validation.md); last, so that the ids of
-- the rules above stay as they were.
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default,
   fall_through) VALUES
  -- driver, spark.driver.maxResultSize exceeded: the limit is the failure, so it is the limit
  -- that is raised (doubled, never to 0 = unlimited); driver.memory only when the limit has
  -- no step left. Spark's default limit is 1g.
  ('driver', 1, 'mode:max_result_size',
   'conf.spark.driver.maxResultSize', 'up', NULL,
   '{"factor": 2, "round": "256m", "max_factor": 8, "ceiling": "16g"}', '1g', true)
ON CONFLICT (error_code, priority) DO NOTHING;
INSERT INTO remediation_rules
  (error_code, priority, condition, target_path, direction, steps, step_by, step_default) VALUES
  -- skew_partition, one partition far above the others (mode skew_hot_key): more partitions
  -- cannot split a hot key, so the heap goes first
  ('skew_partition', 1, 'mode:skew_hot_key',
   'executor.memory', 'up', NULL,
   '{"factor": 2, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL)
ON CONFLICT (error_code, priority) DO NOTHING;
