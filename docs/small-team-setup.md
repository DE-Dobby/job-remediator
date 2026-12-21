# A common small-team setup

This page is for a setup many small data teams end up with, and what the remediator does
in it, task by task. It is written for that shape, not for any one site:

- **Airflow 3.4** with the `LocalExecutor`, in Docker Compose.
- **Spark Standalone**, client mode: a `BashOperator` or a Python task runs `spark-submit`
  against the master, with or without [`remediator spark-submit`](airflow.md#spark-submit-run-by-the-task-itself).
- **Many tasks that are not Spark**: data checks, freshness and lag monitors, commands over
  SSH, HTTP calls, database queries, plain Python.
- **Iceberg tables** in a REST catalog, files on S3-compatible storage.
- Some tasks with `retries=0`, and some killed by `execution_timeout`.

You can run all of it, small, with Docker:
[`examples/quickstart-standalone`](../examples/quickstart-standalone/README.md).

## What the remediator can do here

| Failure | What it does |
|---|---|
| a Spark executor out of memory, or too few partitions | reads the current setting, raises it for the next attempt (**only** if the task is called through the wrapper or `remediator spark-args`, see below) |
| a Spark job that asks for an executor larger than any worker | finds out from the master that none can ever start, says so, escalates; no re-run helps |
| a Spark job killed by `execution_timeout` | tells *hung* (no task finished for `REMEDIATOR_HANG_IDLE_S`) from *slow* (still finishing tasks), see [hangs](hangs.md#a-spark-submit-that-hit-its-deadline) |
| a data check that fails | `escalate`, never re-run: checking again finds the same rows |
| a freshness or lag monitor that is not met | wait 15 minutes, re-run, twice, then escalate |
| SSH: auth refused, host unreachable, the remote command's exit status | auth and exit status: escalate; unreachable: wait and re-run |
| HTTP 429 and 5xx, timeouts | wait and re-run; other 4xx escalate |
| database: refused, starting up, too many connections, deadlock | wait and re-run; bad password, missing table, no privilege: escalate |
| S3 `SlowDown` and 503 | wait 2 minutes, re-run |
| REST catalog: expired token, commit conflict, missing table | token: re-run once; commit conflict: wait 4 minutes and re-run; missing table: escalate |
| a missing Python module | escalate: no re-run installs a package |
| a task killed by `execution_timeout` | *hung*: wait and re-run once; *slow*: escalate (the deadline is too short, not the task stuck) |
| a task with `retries=0` | see [below](#tasks-with-retries0) |
| anything else | `unknown`, escalate |

Every error type is in [failure types](failure-types.md#a-common-small-team-setup); the
waits are in the ledger and you can change them like any rule. In Airflow they apply to
[tasks marked safe to re-run](airflow.md#a-marked-task-waits-longer).

The remediator adds an attempt or changes a setting only for a task marked safe to run twice
([re-run safety](rerun-safety.md)): a monitor reads and writes nothing, but only you know
that. Tag such DAGs `remediator:rerun-safe`, or list the tasks in `job_outputs.yaml`, and
review [external writes and final dispatch requirements](review.md). A task that is not
marked keeps its own Airflow retries, except where there is evidence against running it
again ([when Airflow decides](airflow.md#when-airflow-decides)).

## Turning it on

1. Install the package into the Airflow image; installing it registers the cluster policy
   ([airflow.md](airflow.md#cluster-policy-no-dag-changes)).
2. Create the ledger (`remediator db-init`) and mark the tasks that are safe to run again
   (the DAG tag, or `remediator declare-outputs`).
3. Start with `REMEDIATOR_POLICY=observe`: it records what it would have done and changes
   nothing. Read `remediator report`. Switch to `act` when the list looks right.
4. For Spark, one of the three ways below.

## Spark, called plainly

A `BashOperator` that runs `spark-submit` gives the remediator the task's log and nothing
else. From that it reads what the job ran with, in this order (a later source overrides an
earlier one):

1. `spark-defaults.conf` (`SPARK_CONF_DIR`, `SPARK_HOME/conf`),
2. the `--properties-file`,
3. the command line, from the `Running command:` line a `BashOperator` logs
   (`--executor-memory`, `--conf k=v`, `--num-executors`, …; a value taken from a shell
   variable is not known),
4. Spark's own verbose lines (`(spark.executor.memory,2g)`) when `--verbose` is on,
5. the Standalone master's `/json/` (the application's memory per executor and its cores),
6. the application's event log, if `REMEDIATOR_SPARK_EVENT_LOG_DIR` points at the
   directory (`spark.eventLog.dir`) the policy can read, and the History Server if
   `REMEDIATOR_HISTORY_URL` is set.

The master is looked up at the `--master` host on port 8080, or at
`REMEDIATOR_SPARK_MASTER_UI` (`off` to never ask). The master also tells how much memory
the largest worker has, so a suggestion larger than it is refused: no executor of that size
could start.

That is enough to *decide* "raise `executor.memory` from 512m to 768m". It is not enough to
*apply* it: a policy cannot add an option to somebody else's command. A plain `BashOperator`
therefore gets no new setting: its own retries run unchanged, and when it has none left a
message says what would have been set and how to let it. To get the adjustment applied,
use one of:

- **The wrapper**: `remediator spark-submit --job orders_daily -- --master … app.py`. It
  runs `spark-submit` itself, adds the override for the attempt, and records the outcome.
- **`remediator spark-args`**, for a command you would rather keep as it is:

  ```sh
  spark-submit --master spark://spark-master:7077 --executor-memory 2g \
      $(remediator spark-args --job orders_daily --master spark://spark-master:7077) \
      /opt/jobs/orders.py
  ```

  It prints the option flags of the override in force for that job (nothing if there is
  none), placed after yours so that they win. Spark takes the last of two equal options.

Either way the override and the [`job_outputs.yaml`](rerun-safety.md) entry belong to the
DAG task: two `--job` names in one task share a kept setting, and the file takes one entry
per task, whose `job` is that name. Without the wrapper a successful attempt is not
reported, so a plain task's override is not marked *verified* after it works.

Two limits worth knowing: Spark logs at `WARN` unless you change `log4j2`, so the
"tasks are finishing" evidence for a deadline may be only the event log and the master's
UI; and the master matches an application to a task by its id or, failing that, by name and
start time, so two applications with one name started within seconds of each other can be
confused (the decision is then `unknown` rather than a guess).

## Tasks with `retries=0`

Airflow asks the retry policy about a failed task even when it has no retries, and for
`execution_timeout`. The remediator can therefore always **say** what it would do. What it
can do about it depends on the task:

- **Default: escalate and tell.** The task fails (it had no other outcome), and the person
  told is given the error type, the decision the rules reached, and why it was not carried out
  ("the task has no retries left (retries=0) and the remediator does not re-run it by
  itself").
- **Opt-in: remediator-managed retry.** For a task you say may be run again, the remediator
  clears it itself: it queues the decision for the side judge, which waits the rule's delay
  and calls Airflow's `clearTaskInstances`. Opt in with the DAG tag `remediator:retry`, or the setting `REMEDIATOR_MANAGED_RETRY="dag.task_glob,…"`. The tag
  `remediator:off` still wins. The ordinary gates apply as for any re-run: marked or declared
  safe, the attempt cap (`REMEDIATOR_MAX_TRIES`), budgets, pauses. A task that is not
  declared safe is held and told about, never cleared.

The side judge is the `remediator judge-pending --loop` process; it needs an Airflow
account that may edit the DAG (`REMEDIATOR_AIRFLOW_API_USER`/`_PASSWORD` or `_TOKEN`) and
reads task logs over the REST API with `REMEDIATOR_AIRFLOW_LOG_SOURCE=api`.

Failures Airflow does not ask the policy about are not seen: `AirflowFailException` and a
sensor's own timeout. A task that raises `AirflowFailException` on purpose says "never retry"
and the remediator takes it at its word.

## `execution_timeout`

A task that exceeds its deadline is killed and fails with `AirflowTaskTimeout`; the policy is
told it was a timeout. What happened before the kill decides what it was:

- **A plain task** that printed nothing for `REMEDIATOR_HANG_IDLE_S` (default 600 s) before
  the kill is `timeout_hung`; one still printing is `timeout_slow`; one that printed nothing
  at all stays `task_timeout`.
- **A Spark task** is read from the application: tasks still finishing (event log, master,
  History Server, or the driver's own lines) is `timeout_slow` and escalates; an application
  that is waiting for executors that cannot start is `hang_no_executors`; one whose stage
  has not finished a task for the threshold is `timeout_hung`, which is re-run once if the
  job is declared safe; no evidence at all is `timeout_unknown`.

A deadline that is too short is a configuration, so the answer for *slow* is a person.

## Airflow 3.4

Checked on 3.4.1 with the quick start:

- **Policy loading**: the policy file is imported by the scheduler's DAG processor and by the
  task runner in each worker process, and its retry policy is consulted for a task with
  `retries=0` and for a timeout.
- **Task logs**: written as JSON lines under `logs/dag_id=…/run_id=…/task_id=…/attempt=N.log`;
  read the same way from the directory or from the REST API
  (`/api/v2/dags/…/taskInstances/…/logs/N`).
- **Clear**: `POST /api/v2/dags/{dag}/clearTaskInstances` with a bearer token from
  `/auth/token`.
- `ds` and other date macros are not defined for a manually triggered run in 3.x; use
  compute the date in the command, as the sample does.

## What is simulated in the quick start, and what is real

The sample DAGs produce real failures where a small stack can: a closed port (SSH and
database), a wrong password, an HTTP service that answers 429 and 503, a bucket and a table
that do not exist, a module that is not installed, an executor out of memory, an executor
larger than the worker, a stage that never ends. A few cannot be produced honestly, so
those tasks raise the library's own exception with the library's own message: a database
deadlock, S3 `SlowDown`, an expired catalog token, a catalog commit conflict, a remote
command's exit status and an SSH authentication refusal. They test the reading of the log,
not the service.
