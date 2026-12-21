# Late recovery

A database that is away for forty minutes outlasts a task's retries. Plain Airflow fails
the task, marks everything below it `upstream_failed`, and waits for a person. With one
setting, a task marked safe to re-run keeps being tried until the cause is gone or a
deadline passes, and its downstream tasks simply wait.

## Turn it on

Set how long to keep trying, where Airflow runs (DAG processor and workers), next to the
[cluster policy](airflow.md#cluster-policy-no-dag-changes) settings, and restart them:

```sh
export REMEDIATOR_POLICY=act
export REMEDIATOR_RECOVER_FOR=3h     # 90m, 3h, 1d; empty (the default) is off
```

Run `remediator db-init` once (migration 34). Mark the DAGs or tasks whose re-run is
harmless with the tag `remediator:rerun-safe`
([rerun-safety.md](rerun-safety.md#marking-a-task-in-the-dag)).

It is off by default because it changes two things a team may rely on: a task that fails
for good does so **later** (so does its `on_failure_callback` alert), and its DAG run stays
`running`, holding one of the DAG's `max_active_runs`.

## What is kept alive

All of these have to hold, else nothing changes:

- the task has no Airflow retry left (its own `retries` are used first);
- it is marked safe to re-run, and nothing in the declaration file says otherwise;
- the newest failure is one whose [rule](failure-types.md) says to run it again unchanged:
  a refused connection, a 5xx or 429 answer, an unavailable catalog, and the like.
  Bad credentials, bad data, a missing module or an unknown error are never waited out,
  also when they appear after twenty minutes of refused connections;
- no person paused re-runs, and the [budget](safety-limits.md) allows one more. A recovery
  counts as one automatic re-run however many late runs it takes;
- the next wait ends before the DAG run's `dagrun_timeout`;
- it is a task the cluster policy covers, that does not run `spark-submit` itself and has no
  `retry_policy` of its own.

The first wait is the longer of the task's `retry_delay` and the rule's delay, then it
doubles up to 10 minutes (or stays at the rule's delay when that is longer). So the task
notices the end of an outage within ten minutes. The deadline counts from the failure that
found no retry left; the last wait is cut short to end there. It and the number of late
runs (at most 100) are in the ledger, so restarting the scheduler or a worker changes
neither. During an [automatic pause](safety-limits.md) (many jobs failed at once) the next
run waits until the pause ends. A pause you set stops it.

## How it waits

Airflow 3.4 has a retry-policy answer that
[reschedules](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html)
the task without using a retry. The task shows as `up_for_reschedule`; its try number does
not change, so every late run is written to the same attempt log, and `on_retry_callback`
does not fire. Downstream tasks are not touched: they have not been started and will be
when the task succeeds. When late recovery gives up, the task fails as it would have.

**Airflow 3.3** has no such answer, so there a task is not kept alive past its retries.
Give a task that should outlast an outage more `retries` and a longer `retry_delay`.

## Alerts

While a task is being kept alive nobody is told; one message goes out when late recovery
gives up or cannot start. The exception is a failure whose rule retries at once (an
unavailable catalog, for example), which may still send its usual message when the retries
run out. A run stopped by your own `remediator pause` sends nothing more; the
[summary](daily-summary.md) lists it.

## Downstream tasks that were already stopped

A task can also fail for good and succeed later: a person clears just that task, or
`remediator:retry` does. Airflow leaves the tasks below it `upstream_failed`. With
`REMEDIATOR_RECOVER_FOR` set, the success of a task marked safe starts them again, in the
same DAG run. This needs Airflow's API, so set where the workers run:

```sh
export REMEDIATOR_AIRFLOW_API_URL=http://airflow:8080
export REMEDIATOR_AIRFLOW_API_USER=remediator
export REMEDIATOR_AIRFLOW_API_PASSWORD=...        # an account that may clear task instances
```

Only a task that is `upstream_failed`, that is marked safe itself, and whose every upstream
succeeded or is started here is cleared. A task with a second failed upstream waits for that
one. Tasks that succeeded, are running, were skipped by a branch, or were marked by a person
are not touched. Trigger rules other than `all_success` and `none_failed*` are left alone.
Nothing is started when re-runs are paused or out of budget, the DAG is paused, or the run
is past its `dagrun_timeout`. Each success is acted on once.

A downstream task's own `on_failure_callback` does not fire for `upstream_failed`, but a
DAG-level failure callback has already fired if the run ended before the task was cleared.

## Seeing it

The task log says at each step what it does and until when. The ledger's `recovery` table
has one row per task try that was kept alive (`waiting`, `recovered`, `gave_up` and why),
and the [morning summary](daily-summary.md) counts them.
