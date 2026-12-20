# A job that hangs

A driver waiting for executors that never schedule, a task stuck on a connection, a
commit that does not return: none of these fails, so nothing asks for a judgment. The
four hang types and their rules are in [failure types](failure-types.md#hangs).

## What happens

1. **The scheduler notices**, because only it knows the deadline. In Airflow that is
   the task's `execution_timeout`, set per job (for the reproduction jobs, `timeout_s`
   in [`faults/jobs.yaml`](../faults/jobs.yaml)). Without one, a hung job is not
   detected.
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
   runs and [re-run safety](rerun-safety.md) apply. `hang_stuck_commit` is never re-run
   and has no candidate a model could be asked about.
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

## A spark-submit that hit its deadline

A task that runs `spark-submit` itself (Standalone, client mode) has no pods to read, so the
timeout is judged from the task log, the master and the event log
([a common setup](small-team-setup.md#execution_timeout)):

| Error type (mode) | What was seen | Action |
|---|---|---|
| `hang_no_executors` (`standalone_too_large`) | the master has workers, none has the memory or cores one executor needs (`--executor-memory` larger than the largest worker), and "Initial job has not accepted any resources" repeats | `escalate`: no re-run changes the cluster |
| `hang_no_executors` (`standalone_no_resources`) | the same warning, but a worker could hold the executor (it is busy or absent) | `retry_after`, as for pods that are Pending |
| `timeout_hung` (`spark_no_progress`) | executors ran, and no task finished for `REMEDIATOR_HANG_IDLE_S` before the kill | `retry_after` 300s once, if the job's outputs are declared safe |
| `timeout_slow` (`spark_progressing`) | tasks were still finishing | `escalate`: raise the deadline or shrink the job |
| `timeout_unknown` (`no_progress_evidence`) | nothing says (no event log, no master, no task lines) | `escalate` |

The last task's finish time comes from the event log (`REMEDIATOR_SPARK_EVENT_LOG_DIR`, the
`spark.eventLog.dir` as the policy sees it, uncompressed), then from the History Server,
then from the driver's own `Finished task` lines. Spark logs those at `INFO`; with the
default `WARN` they are absent, which is why the event log is the better source.

## Run on the cluster

k3d on one machine, 2026-12-14, with the two jobs kept for it
([reproducing a hang](reproduction-jobs.md#hang)).

- `hang_no_executors` asks for a 4g executor that no node can hold (deadline 150s):
  judged `hang_no_executors` 2s after the deadline, stopped 2s later, submitted again
  302s after that, timed out again and escalated.
- `hang_stuck_stage` runs tasks that sleep forever (deadline 180s,
  `REMEDIATOR_HANG_IDLE_S=60`): read through the pod proxy as 0 of 2 tasks done and none
  finished for 173s, judged `hang_stuck_stage`, stopped, re-run 17s later, and escalated
  at the second timeout. Declared `rerun_safe: "no"`, the same job was escalated at its
  first timeout (`declared_unsafe`).

`hang_stuck_commit`, `timeout_unknown`, the History Server fallback, executors waiting
for an image and a job that cannot be stopped were not reproduced; the tests play those
with hand-written pods, REST answers and log lines.

## Limits

- A hung job is detected only through the task's `execution_timeout`; a job without
  one hangs unnoticed, and a deadline that should only warn (an SLA) is not handled.
- Of `hang_no_executors` only the case of executors that fit no node was produced on a
  cluster.
- What "hung" means is one number, `REMEDIATOR_HANG_IDLE_S`: no task of an active stage
  finished for that long. It is a placeholder; a stage whose tasks each take longer
  than that is read as stuck.
- The live picture needs the driver's REST API (`spark.ui.enabled`, the default) and
  `get` on `pods/proxy` ([RBAC](kubernetes.md#rbac)); otherwise the History Server is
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
