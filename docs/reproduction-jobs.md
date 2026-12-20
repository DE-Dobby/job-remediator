# Reproduction jobs

Twelve jobs in [`faults/`](../faults/) produce failures on the local cluster; their
settings are in [`faults/jobs.yaml`](../faults/jobs.yaml) and each has a DAG
(`spark_<job>`) in [`dags/spark_jobs.py`](../dags/spark_jobs.py). Bring the stack up
first ([quick start](install.md#the-local-k3d-stack)).

| Jobs | What they reproduce |
|---|---|
| seven that fail by themselves | `python_mem` (two modes), `driver`, `jdbc_partition`, `skew_partition` (`few_partitions`), `heap` (`skew_agg`), `non_resource` |
| `commit_conflict_a`, `_b`, `_c` | [a commit conflict](#commit-conflict) between three writers |
| `hang_no_executors`, `hang_stuck_stage` | [a hang](#hang): they do not fail at all |

```sh
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_udf_oom_killed
make failures
```

### Run through Airflow, 2026-12-14

Every job through its DAG on the rebuilt stack (k3d, Airflow 3.3.2 on the host,
synchronous judging, `REMEDIATOR_HANG_IDLE_S=60`, `REMEDIATOR_STEPDOWN_AFTER_RUNS=1`,
the cluster policy in `observe`). The ledger has every attempt.

| Job | Attempts | Judged and decided |
|---|---|---|
| `few_partitions` | 2, completed | `skew_partition`: `shuffle.partitions` 2 to 200 |
| `skew_agg` | 2, completed | `heap`: `executor.memory` 640m to 1g (a relative step) |
| `udf_oom_killed` | 3, completed | `python_mem`: `arrow.maxBytesPerBatch` 1g, 256m, 64m |
| `udf_pyspark_memory` | 3, completed | `python_mem`: `executor.pyspark.memory` 256m, 512m, 1g |
| `jdbc_single_partition` | 2, completed | `jdbc_partition`: `JDBC_NUM_PARTITIONS` 1 to 4 |
| `ansi_error` | 1, failed | `non_resource`: escalated |
| `driver_broadcast` | 2, failed | `driver`: `driver.memory` 1g to 1536m, then escalated: 2304m fits no node |
| `commit_conflict_a`, `_b`, `_c` | 1, 3 and 2; all completed | `commit_conflict`: `retry_after` 250-287s; one incident; see [re-run safety](rerun-safety.md#the-iceberg-check-on-a-real-table) for the run with the Iceberg check |
| `hang_no_executors` | 2, failed | `hang_no_executors`: re-run after 300s, then escalated; stopped each time |
| `hang_stuck_stage` | 2, failed | `hang_stuck_stage`: re-run, then escalated; stopped each time |

Run again, `few_partitions`, `skew_agg` and `udf_pyspark_memory` completed on their kept
values; the run after that stepped each back one step, failed, and completed on the
kept value ([limitations](limitations.md#re-runs-and-overrides)). The plain-task DAGs
under the `observe` policy: `plain_denied` judged `permission_denied` on each of its
three attempts, the other two not judged. `remediator cleanup --dry-run` kept all 35
SparkApplications (7 days); with `--retention-days 0` it would have deleted all 35 and
their 110 pods. `driver_broadcast` and `ansi_error` were also run
[judged outside the task](airflow.md#judging-outside-the-task).

## Commit conflict

`commit_conflict_a`, `_b` and `_c` are one job
([`faults/jobs/iceberg_commit_conflict.py`](../faults/jobs/iceberg_commit_conflict.py))
run as three writers of one Iceberg table, `lake.repro.orders`. Each replaces the same
partition repeatedly for three minutes. The table has `commit.retry.num-retries=0`, so a
writer whose commit lost fails with `CommitFailedException`. The catalog is Iceberg's
JDBC catalog in the `ops` Postgres database; the files are on MinIO. The three declare
the same write target (`config/job_outputs.yaml`), which is what groups their failures.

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

## Hang

`hang_no_executors` and `hang_stuck_stage` are one job
([`faults/jobs/hang_sleep.py`](../faults/jobs/hang_sleep.py)) whose two tasks sleep for
a day. They differ in `faults/jobs.yaml`: the first asks for a 4g executor, which fits
on no 3.5GiB node, so the driver runs and no task ever starts; the second gets its
executors and its tasks never finish. Each has a deadline (`timeout_s`, 150s and 180s),
which the DAG sets as the task's `execution_timeout`.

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
What the run on 2026-12-14 did is in [hangs.md](hangs.md#run-on-the-cluster).

## Plain tasks for the cluster policy

[`dags/plain_tasks.py`](../dags/plain_tasks.py) has three DAGs that do not mention the
remediator; see [airflow.md](airflow.md#try-it).
