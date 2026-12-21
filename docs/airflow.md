# Airflow

Five ways to use the remediator with Airflow:

| Way | What it covers | DAG change |
|---|---|---|
| [`RemediatedSparkJob`](#in-the-dag) | SparkApplications: full evidence, overrides, hang handling | yes |
| [`remediator spark-submit`](#spark-submit-run-by-the-task-itself) | a task that runs `spark-submit` itself (Standalone, `local[N]`, YARN): settings adjusted and kept, as for a SparkApplication | the spark-submit call |
| [Cluster policy](#cluster-policy-no-dag-changes) | any task, judged as a plain task from its log; `observe` or `act` | no |
| [`remediator dbt`](dbt.md) | a task that runs `dbt build/run/test/seed/snapshot`: a retry runs only the failed and skipped nodes | the command |
| [`observe` command](#recording-only) | past failures in task logs; record only | no |

In the DAG, `Remediate` can also judge [outside the task](#judging-outside-the-task), so
the worker slot is not held while a failure is judged.

Setting up the local Airflow is in [`infra/airflow/README.md`](../infra/airflow/README.md).

## In the DAG

The DAGs in [`dags/spark_jobs.py`](../dags/spark_jobs.py) name the remediator
themselves: a `RemediatedSparkJob` with `retry_policy=Remediate(...)`. Only
`RemediatedSparkJob` submits SparkApplications and applies overrides.

### From the SparkApplication you already have

Point `template=` at your manifest: a YAML file (absolute, or relative to the DAG file)
or a dict. It is rendered with Jinja and the task's context like any Airflow template,
named for the attempt, labelled, and each override is set at its place:

```python
from remediator.adapters.airflow import Remediate
from remediator.adapters.airflow_spark import RemediatedSparkJob

RemediatedSparkJob(
    task_id="run",
    job="orders_daily",
    template="templates/orders_sparkapp.yaml",   # an ordinary SparkApplication
    namespace="spark-jobs",
    delete_on_termination=False,
    reattach_on_restart=False,
    random_name_suffix=True,
    retries=3,
    retry_policy=Remediate("orders_daily", workflow_id="orders", task_id="run"),
)
```

| Override path | Set in the manifest |
|---|---|
| `conf.<key>` | `spec.sparkConf.<key>` (a string) |
| `env.<NAME>` | `spec.driver.env` and `spec.executor.env` (the entry is replaced) |
| `driver.memory`, `driver.memoryOverhead`, `driver.cores` | `spec.driver.*` |
| `executor.memory`, `executor.memoryOverhead`, `executor.cores`, `executor.instances` | `spec.executor.*` |

`coreLimit` and `coreRequest` are accepted on either side too; `cores` and `instances`
are written as integers. A path that has no place in a SparkApplication fails the
submission rather than run the job without the override. Everything else in the
manifest is left as it is. The code is
[`remediator/jobtypes/spark/template.py`](../remediator/jobtypes/spark/template.py);
`template.renderer(manifest)` gives the same as a `render=` function, to build on.

A manifest built in code keeps `render=(job, name, settings) -> YAML text`, as
[`dags/spark_jobs.py`](../dags/spark_jobs.py) does from `faults/jobs.yaml`.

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

Written by hand, that log has no settings in it. For a task that calls `spark-submit`
through the wrapper below it has them, and the path is a full one. A `BashOperator` that
runs `spark-submit` plainly is read too: the settings come from its logged command, from
`spark-defaults.conf`, from the Standalone master and from the event log
([a common setup](small-team-setup.md#spark-called-plainly)), and `remediator spark-args`
lets it take an override without the wrapper (below).

### spark-submit run by the task itself

A task that runs `spark-submit` in client mode (a Python `@task` calling `subprocess`,
a `BashOperator`) gets the same decisions as a `RemediatedSparkJob` by calling the
wrapper instead of the program:

```python
from airflow.sdk import get_current_context, task
from remediator import spark_submit

@task(retries=2, retry_policy=Remediate("orders_daily"))      # or cover the DAG by the cluster policy
def load():
    context = get_current_context()
    res = spark_submit.submit("orders_daily", [
        "--master", "spark://spark-master:7077", "--executor-memory", "2g",
        "--conf", "spark.sql.shuffle.partitions=200", "/opt/jobs/orders.py",
        "--date", context["ds"],
    ], context=context)
    if not res.ok:
        raise RuntimeError(f"spark-submit exited with {res.rc}")
```

```sh
# a BashOperator: Airflow's AIRFLOW_CTX_* variables name the run
remediator spark-submit --job orders_daily -- \
    --master local[4] --driver-memory 2g /opt/jobs/orders.py --date {{ ds }}
```

The wrapper also checks [declared append results](verification.md), and verifies each run's
output exactly for a task declared with [`verify:`](verification.md#quick-start). Always check
the wrapper result.

What it does, in order:

1. Reads the settings the ledger holds for this task and attempt (the ones kept from a run
   that succeeded with them, and the ones the last failure was judged to need) and writes
   them into the arguments: `executor.memory` replaces `--executor-memory`, `conf.<key>`
   replaces that `--conf`, and so on. Everything else in the command line is left as it
   is. A named submission requires a readable ledger to check for append declarations.
2. Knows what it runs with: the arguments, `--properties-file` and `spark-defaults.conf`
   (from `SPARK_CONF_DIR`, else `SPARK_HOME/conf`); a memory nobody set is taken as
   Spark's default, 1g. The rules step from these values (1g to 2g, 4g to 8g).
3. Runs the program (`$SPARK_SUBMIT`, else `spark-submit`), echoing its output.
4. Writes into the task log what the collector reads: `spark-submit <job>: conf {…}`
   (the settings the attempt ran with; values of secret-looking keys are removed),
   `spark| <line>` for the driver output that matters (INFO lines are dropped, except
   commits and the application id; the last 400 lines), and
   `spark-submit <job>: rc=<n> <s>s`.
5. With a Spark REST base URL (`--history-url`, or `REMEDIATOR_HISTORY_URL` set in the
   environment) it reads the History Server's record of a failed run, as the Kubernetes
   collector does: failed stage shapes, executor peaks, the SQL plan, and whether the
   run had reached its write ([re-run safety](rerun-safety.md#when-an-attempt-cannot-have-written)).
   Without one that evidence stays empty and the write is "may have written".
6. Records the attempt, so a setting that let a run succeed is kept for the next ones.

Who judges the failure afterwards is Airflow's retry hook, as for any task: attach
`Remediate("<job>")` to the task (`REMEDIATOR_SPARK_COLLECTOR=airflow_log` and the log
directory, which defaults to Airflow's own `base_log_folder`), or let the
[cluster policy](#cluster-policy-no-dag-changes) cover the DAG: it sees the wrapper's
lines in the task log and judges that task as a Spark job under the wrapper's job name,
not as a plain task. Re-run safety and the hold of a job nobody declared safe apply
unchanged; declare the outputs under the `--job` name
([rerun-safety.md](rerun-safety.md)).

Which settings can be applied depends on where the driver runs:

| Master | `executor.memory`, `cores`, `instances` | `*.memoryOverhead` | `driver.memory` |
|---|---|---|---|
| `local[N]` | `executor.memory` is applied to the driver, the only JVM; the others do not exist | refused (`blocked`): nothing to raise | applied |
| `spark://` (Standalone) | applied | refused: no containers | applied |
| `yarn` (client mode) | applied | executor: applied; driver: refused, it runs in the task | applied |

A refused setting ends the run as an escalation; it is not re-run unchanged. Cluster
deploy modes and Kubernetes masters pass through, but the driver output is not in the
wrapper's pipe then, so only the exit code and the launcher's output are evidence.
Tested with a fake `spark-submit` (and, where Spark is installed, by hand); not run
against a real YARN or Standalone cluster.

### spark-submit in a BashOperator, without the wrapper

The task's own log is enough to *decide* an adjustment; applying it needs the command to
ask. `remediator spark-args --job NAME [--master URL]` prints the override flags in force
for the job (nothing if there is none) and goes into the command, after your own options:

```sh
spark-submit --master spark://spark-master:7077 --executor-memory 2g \
    $(remediator spark-args --job orders_daily --master spark://spark-master:7077) \
    /opt/jobs/orders.py
```

Without it, a plain Spark task whose decision is `adjust` gets no new setting. While it has
Airflow retries it uses them unchanged; when it has none it fails, and a person is told
which setting would have been raised and how to allow it (with `REMEDIATOR_STRICT=on` it
fails at once).

### Reading the log over the REST API

The log is read from the directory, or over Airflow 3's REST API when the directory
cannot be mounted where the judgment runs: `REMEDIATOR_AIRFLOW_LOG_SOURCE=api` (for
Spark, `REMEDIATOR_SPARK_COLLECTOR=airflow_api` says the same) with
`REMEDIATOR_AIRFLOW_API_URL`.

- It only sends GET requests: one attempt's log (`…/taskInstances/{task}/logs/{try}`,
  following `continuation_token`), the failed task instances and their tries.
- Credentials are read from the process environment, never from `.env`:
  `REMEDIATOR_AIRFLOW_API_TOKEN` (a bearer token), or `REMEDIATOR_AIRFLOW_API_USER` and
  `_PASSWORD`, exchanged once at `POST /auth/token` because Airflow 3 takes no basic
  auth on `/api/v2`. A read-only account is enough.
- A missing log (404) is "no such attempt", not an error; a timeout
  (`REMEDIATOR_AIRFLOW_API_TIMEOUT_S`, default 10) or a refusal ends the judgment with
  an error. The task's own retry settings then apply ([when Airflow
  decides](#when-airflow-decides)).

Checked by hand against a local Airflow 3.3.2 and 3.4.1; the tests use a fake server.

## Input row counts

A [verified size range](classifier.md#measuring-the-input) can change a score only if the
judgment knows how many rows the retry will read. The Airflow integration looks for the
count itself, from places that cost nothing to read, so a DAG needs no change. This
applies to the cluster policy, `Remediate` and the side judge alike. Sources, first
answer wins:

| # | Source | How to supply it |
|---|---|---|
| 1 | a callback | `Remediate("job", input_rows=fn)`, or `REMEDIATOR_INPUT_ROWS_HOOK=package.module:function` for the cluster policy. `fn(run, context)` returns the count or `None` |
| 2 | task metadata | `params["input_rows"]`, `dag_run.conf["input_rows"]`, or an XCom with the key `input_rows` pushed by the task |
| 3 | the task log | a line `remediator: input_rows=<n>` (`input_size.report(n)`), or `remediator spark-submit --input-rows <n>` / `REMEDIATOR_INPUT_ROWS` / `spark_submit.submit(..., input_rows=n)` |

```python
# one line in a task that already counts its input, before the heavy work
from remediator import input_size
input_size.report(len(manifest))
```

The count must be of the complete input, measured before the retry, and only where record
sizes are comparable across runs. Counts from a failed Spark attempt's own stage metrics are
not used: a stage that died part way has read only part of its input, and a low number would
make a retry look safer than it is.

Anything else is treated as no count and the judgment is exactly what it was before: a
missing source, an unreadable log, a callback that raises, a negative number, a float, a
boolean or text that is not digits. The count never gives permission. It only lets a verified
range lower or raise a score the same way `--input-rows` does. In async mode the count is
stored with the queued failure.

## A task that is not a Spark job

Job type `airflow_task` judges any other Airflow task from the same task logs:
the exception it failed with and its causes, the task runner's own error when the task
never ran, the last error lines, an exit code if the log states one, and the try
number. Nothing Spark is parsed and there is no setting to move, so its rules only
re-run as-is, re-run later, or escalate
([its types](failure-types.md#plain-airflow-tasks)), among them [five told apart by
wording](failure-types.md#plain-tasks-told-apart-by-wording): a freshness or lag monitor
not met, a failed validation, a report of an upstream failure, an SSH command's non-zero
exit and a timeout. A failure that matches nothing is `unknown` → `escalate`. The `retry_after` caps count attempts of one run.

### Incidents by resource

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

## Recording only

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
the failures came to. Run again, it changes nothing. The outcome of such a decision
stays `pending` and closes as `unobserved`: the scheduler's next attempt was its own,
not this decision being executed.

This is **not** the "shadow" in "[Jev in shadow mode](jev.md)". There the rule's
decision is returned to the scheduler and followed, and only the model's scores are
kept aside. Here the rule's decision itself is only recorded.

## Cluster policy (no DAG changes)

For DAGs nobody wants to edit there is an Airflow
[cluster policy](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/cluster-policies.html):
Airflow calls its `task_policy(task)` for every task of every DAG it loads, and the
policy gives the tasks it covers a `retry_policy`
([`remediator/adapters/airflow_policy.py`](../remediator/adapters/airflow_policy.py)).

### Enable it

Install the package where Airflow runs (the DAG processor and every worker). That is all
Airflow needs: the package registers the policy as an
[Airflow plugin](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/plugins.html),
so no file is copied into Airflow's configuration. Then set the ledger and the mode in the
same places and restart them:

```sh
export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
export REMEDIATOR_POLICY=observe      # off (default) | observe | act
```

Installing changes nothing: with `REMEDIATOR_POLICY` unset or `off` (or any word that is
not a mode) no task is touched.

Judging and retrying inside the task needs no Airflow API URL or credentials: the worker
already knows which attempt it is running. They are needed where the remediator clears a
task (`REMEDIATOR_JUDGE_MODE=async`, `remediator:retry`, `REMEDIATOR_MANAGED_RETRY`) and
to read logs over the API.

A checkout that runs the code without installing it loads the policy from
[`infra/airflow/config/airflow_local_settings.py`](../infra/airflow/config/airflow_local_settings.py)
instead. Both at once is harmless: a task that already has a policy is left alone.

### Which tasks

Turning it on still covers nothing until a DAG or a setting says so:

| Opt in or out | How |
|---|---|
| a DAG, by its owner | tag it `remediator` |
| a DAG, held at recording only | tag it `remediator:observe`, even where the deployment acts |
| a DAG whose tasks are harmless to run again | tag it `remediator:rerun-safe`, or `remediator:rerun-safe:<task_id>` ([rerun-safety.md](rerun-safety.md#marking-a-task-in-the-dag)) |
| DAGs or tasks, with no edit at all | `REMEDIATOR_POLICY_INCLUDE`: comma separated patterns of a `dag_id` or a `dag_id.task_id` (`etl_*`, `*.load`); `*` is every task |
| out, by setting | `REMEDIATOR_POLICY_EXCLUDE`, the same patterns; wins over a tag and an inclusion |
| out, by the DAG's owner | tag it `remediator:off`; wins over everything |

A task that already has a `retry_policy` is never touched, so the DAGs that attach the
remediator themselves run as before. The deployment's mode is the most a task gets: a
tag cannot make a DAG act where the deployment only observes.

### What it changes

A covered task gets a `retry_policy` and nothing else: its operator, arguments,
`retries`, `retry_delay` and callbacks stay. When an attempt fails, the policy judges it
as job type `airflow_task` from the attempt's own task log, in the worker, before
Airflow decides the task's next state:

| Mode | What happens after a failure |
|---|---|
| `observe` | the failure and the decision the rules would have made are stored (`decision.mode = 'observe'`, as [`observe`](#recording-only) stores them); Airflow's own retry settings decide |
| `act` | the decision is followed, as [below](#when-airflow-decides) |

The policy never raises, so a DAG always loads. The task log is read from Airflow's own
`[logging] base_log_folder` unless `REMEDIATOR_AIRFLOW_LOG_DIR` or the REST API source is
set.

### When Airflow decides

Turning the remediator on should never leave a task worse off than plain Airflow. So in
`act` mode it ends a task's retries only on positive evidence, adds anything of its own only
for a task marked safe to run again, and otherwise leaves the task's `retries` and
`retry_delay` to decide.

| The failure | What happens |
|---|---|
| running again cannot help: bad credentials or permission, wrong data or schema, missing module, HTTP 4xx, failed validation, a maintenance guard, an executor that can never start | the task fails now |
| a write may have happened and the other side may have kept it: commit state unknown, connection lost while writing | the task fails now, unless it is marked safe: then it retries |
| the evidence shows a write had started, or the task is declared unsafe (`no`) and nothing shows it wrote nothing | the task fails now, unless it is declared safe |
| an output could not be [verified](verification.md), or the one [memory retry](oom-retry.md) was used | the task fails now |
| you paused it (`remediator pause`) and the rules wanted a re-run | the task fails now |
| a re-run the rules want, for a task marked safe | retried, with the changed setting if the rule makes one, after [the longer wait](#a-marked-task-waits-longer) |
| anything else: not declared, unknown error, an attempt cap or budget reached, a setting that cannot be applied | the task's own retries, unchanged |
| it cannot be judged: ledger down, log missing, no run id, any error in the policy | the task's own retries, and one line in the task log with what to check. A missing log costs up to `REMEDIATOR_POLICY_LOG_WAIT_S` (5 s) per failed attempt |

Marked safe means `rerun_safe: "yes"` on every output, from the DAG tag or the file. A
file that also says `external_writes: unsafe` does not count. `rerun_safe: "no"` and
[output verification](verification.md) still stop the task.

#### A marked task waits longer

An outage often lasts longer than a short `retry_delay` repeated a few times. For a task
marked safe, each retry therefore waits the **longer** of the task's own delay (with
`retry_exponential_backoff` and `max_retry_delay` as Airflow computes them) and the delay
of the rule for that failure, for example 120 s for a database that refuses connections
and 300 s for another service that does. This is meant to make such a task **slower than
under plain Airflow**: it spends its attempts over a longer time. It never changes how many
attempts there are. A failure with no waiting rule, and every task that is not marked,
keeps exactly its own delay. When the ledger is down or the failure cannot be judged, so
does a marked one. Check that a `dagrun_timeout` leaves room for the waits.

An outage longer than all the retries can be waited out with
[`REMEDIATOR_RECOVER_FOR`](late-recovery.md).

While Airflow still has retries, a failure left to it sends no notification; the alert comes
when the task has none left. (A budget or mass-failure message is still sent.)

`REMEDIATOR_STRICT=on` holds for a person every failure that cannot be shown safe instead:
a task not declared safe, a failure that could not be judged, a rule's attempt cap or a
budget all fail the task, and a rule's delay replaces `retry_delay`.

### Tasks with `retries=0`, and `REMEDIATOR_MANAGED_RETRY`

The retry policy is consulted for a task with no retries and for a timeout, but a `retry`
decision has nothing to retry with. The task fails, a person is told what the rules
would have done, and nothing is re-run, unless the task opted in with the DAG tag
`remediator:retry` or `REMEDIATOR_MANAGED_RETRY` (comma-separated `dag.task` globs): then the
decision is queued for the side judge (`remediator judge-pending --loop`), which clears the
task through the REST API after the rule's delay. Same gates as any re-run
([small-team setup](small-team-setup.md#tasks-with-retries0)).

### What it does not do

- It judges every covered task from its task log. A Spark job gets no pods or stage
  shapes this way. A `spark-submit` task gets what its command, the master and the event
  log say (above), but no setting is moved unless the task calls the wrapper or
  `remediator spark-args`, and a job left running by a timed-out task is not stopped. A
  SparkApplication needs `RemediatedSparkJob`: applying overrides needs the manifest
  rendered at submit time, which a policy cannot add to someone else's operator.
- In `act` it cannot add attempts (apart from the opt-in
  [managed retry](#tasks-with-retries0-and-remediator_managed_retry)). Its own caps
  (`REMEDIATOR_MAX_TRIES`, default 3) limit only what it adds: a task with `retries=5`
  still gets five retries, unless `REMEDIATOR_STRICT=on`.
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

### Try it

[`dags/plain_tasks.py`](../dags/plain_tasks.py) has three DAGs that do not mention the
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

### Run on the cluster

k3d on one machine, Airflow 3.3.2 on the host, 2026-12-14, with these DAGs.

- With `observe`: `plain_denied` was judged `permission_denied` in each of its three
  attempts (the rules would escalate), 0.1s after the failure was logged, and Airflow
  ran all three as it would have; `plain_refused` and `plain_opted_out` were not judged.
- With `act` and the settings above: `plain_denied` failed after its first attempt;
  `plain_refused` was judged `service_unreachable`, re-run after 300s twice (attempts at
  04:09:34, 04:14:36 and 04:19:44) and stopped at the third; `plain_opted_out` ran its
  three attempts 18s apart, unjudged; `spark_ansi_error`, which attaches the remediator
  itself, was judged from its SparkApplication and escalated as before.
- Not run there: a mapped task, the REST API as the log source, a ledger that does not
  answer, a failure no rule knows, and a success after a re-run; unit tests cover all
  but the last.

## Judging outside the task

By default a failed task is judged inside its retry policy: the worker slot is held
while the evidence is read (the SparkApplication, pods, driver log, History Server)
and the rules decide, usually a few seconds, up to the History Server wait and the
commit check for a job that may have written. With `Remediate(..., mode="async")`, or
`REMEDIATOR_JUDGE_MODE=async` for every `Remediate`, the policy only queues the failure
in the ledger (`judge_queue`) and fails the task at once. A side judge does the rest:

```sh
remediator judge-pending --loop               # a long-running worker
remediator judge-pending                      # one pass, e.g. from cron every minute
remediator judge-pending --observe            # record decisions only, re-run nothing
```

For each queued failure it judges it as the policy would (a timed-out job is read
while it still runs), stops what is left of the attempt, and, when the decision is a
re-run, clears the failed task instance over Airflow's REST API
(`POST /api/v2/dags/{dag}/clearTaskInstances`, the failed task and its downstream,
the DAG run set running again). The next try reads the override as any try does. A
`retry_after` is cleared once its delay has passed; an escalation is left failed. A
step that raises (the cluster or Airflow does not answer) is tried again later, 30s
doubling to an hour, and given up after `REMEDIATOR_SIDE_JUDGE_MAX_TRIES`. Several side
judges can share a ledger: a row is locked while it is worked on.

The side judge needs `REMEDIATOR_AIRFLOW_API_URL` and an account that may clear the
DAG's tasks (`REMEDIATOR_AIRFLOW_API_TOKEN`, or `_USER` and `_PASSWORD`); only Airflow
can be asked to re-run. `--observe` needs neither.

| | sync (default) | async |
|---|---|---|
| worker slot during judgment | held | released at once |
| who re-runs | Airflow's own retry (`retries`, `retry_delay`) | the side judge, by clearing the task; `REMEDIATOR_MAX_TRIES` is the cap and `retries` is not used |
| between failure and re-run | the task is `up_for_retry` | the task and the DAG run are `failed` until cleared: failure callbacks and alerts fire for every failure, including ones that are re-run, and with `max_active_runs` the next run may start first |
| when the remediator is down | the task's own retry settings | the same if the failure cannot be queued; a queued one waits for the side judge |
| a hung job | stopped right after it is read | keeps running until the side judge reads and stops it |
| a cluster that does not answer | not judged: the task's own retry settings, unless its job is still running and cannot be stopped | judged later, when it answers |

`async` takes over retrying: every failure fails the task at once, and only the side judge
brings it back, under its own rules. A task that is not marked safe, or whose failure no
rule knows, is then **not** re-run, although Airflow's `retries` would have re-run it. Use
it only for tasks where that is what you want.

The cluster policy (`RemediateTask`) judges in the task in either mode.

**Run on the cluster** (k3d, Airflow 3.3.2 on the host, 2026-12-14, `REMEDIATOR_JUDGE_MODE=async`
and `judge-pending --loop`). `spark_driver_broadcast` try 1 failed at 11:20:03 and was
queued a second later; the side judge decided `driver.memory` 1g to 1536m, cleared the
task at 11:20:09, and try 2 was submitted with 1536m at 11:20:12. It failed again and
was escalated (2304m fits no node), as was `spark_ansi_error` on its first try; both
tasks stayed failed. Not run there: `retry_after` through the side judge, a side judge
that cannot reach Airflow, and several side judges at once; unit tests cover them.

## Limits

- A resource incident stays inside one Airflow deployment. The recurrence cap counts
  runs of one job: ten jobs failing on one dead service each get their own three
  re-runs before each is escalated.
- Over the REST API, `observe` asks for every failed task instance and then for the
  tries of each: one request per task instance. Use `--dag` and `--since` on a small
  API server.
- The task-log collector knows one job's conventions: the `spark| ` prefix, the
  `rc=<n>` line, exit code 3 and the Korean wording of its candidate-cap guard. Another
  job's task log gives the task's exception and the driver's exceptions, nothing more.
  The wrapper writes the first two, so a job that uses it needs no conventions of its own.
- A task that runs `spark-submit` without the wrapper is judged from its log only, with no
  setting known: nothing is adjusted for it.
- The wrapper cannot see settings that spark-submit takes from places it does not read
  (`spark-env.sh`, a `SPARK_CONF_DIR` it does not know of). A value it thinks lower than
  the real one makes a step too small, or lower than what the job had.
- The driver output in the evidence is thin: INFO lines are dropped, only the last 400
  kept lines are logged, and each is cut at 1000 characters.
