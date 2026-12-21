# Quick start for a common small-team setup

Airflow 3.4 (`LocalExecutor`), Spark Standalone in client mode, an Iceberg REST catalog on
S3-compatible storage, Postgres, and sample DAGs of Spark and non-Spark tasks that fail in
the ways such tasks fail. What the remediator does with each is in
[docs/small-team-setup.md](../../docs/small-team-setup.md).

Local only: it binds to `127.0.0.1`, has no login and uses throwaway passwords.

## What you need

Docker with Compose v2 and about **7 GB** of free memory for the Docker VM (every service
has a limit; they add up to about 6.5 GB, and the first build downloads the Airflow, Spark and
Iceberg images, a few GB). Ports 8080 (Airflow) and 8081 (the Spark master) on the host, or
set `QS_PORT` and `QS_SPARK_UI_PORT`.

| Service | What | Memory limit |
|---|---|---|
| `postgres` | Airflow's database and the remediator's ledger (`ops`) | 320 MB |
| `s3` | S3-compatible storage (SeaweedFS) | 384 MB |
| `iceberg-rest` | the Iceberg REST catalog | 640 MB |
| `spark-master`, `spark-worker` | Spark Standalone, one worker (2 cores, 2 GB for executors) | 384 MB, 2.7 GB |
| `flaky` | an HTTP service that answers 429 and 503 | 96 MB |
| `airflow` | api server, scheduler, DAG processor in one; `spark-submit` runs here | 2.6 GB |
| `judge` | the side judge: clears tasks that have no retries left | 256 MB |
| `init`, `remediator` | one-off: ledger and Airflow migrations; the command line | |

## 1. Observe

```sh
cd examples/quickstart-standalone
docker compose up -d --build              # observe mode: it records, changes nothing
docker compose ps                         # wait for airflow (healthy)
for d in demo_plain_tasks demo_timeouts demo_retries_zero demo_spark_standalone; do
  docker compose exec -T airflow airflow dags trigger $d; done
```

The Spark DAG runs one application at a time (pool `spark`, one slot) and its deadlines are
90 to 150 seconds, so give the whole set 25 to 35 minutes. Watch it at
<http://127.0.0.1:8080> and the master at <http://127.0.0.1:8081>.

```sh
docker compose run --rm remediator report       # what it saw and what it would have done
docker compose run --rm remediator doctor
```

Look for: each plain task as the type that names its failure (not `unknown`); the three
`oom_*` tasks as `heap`, with `executor.memory` 512m read from the command and 768m the
suggestion; `oversized_executor` as `hang_no_executors`; `stuck_job` as hung and `slow_job`
as slow.

## 2. Act

```sh
REMEDIATOR_POLICY=act docker compose up -d      # recreates airflow and judge
# trigger the DAGs again (the same four commands)
docker compose run --rm remediator report
```

What changes:

- `oom_wrapper` and `oom_args` fail once on 512m and succeed on the second try with 768m:
  the override is applied on the Standalone cluster (see the `Executor` column of the app in
  the master's UI, or `docker compose logs judge`). `oom_plain`, the same job called without
  either, gets no new setting: it uses its own Airflow retries unchanged.
- `http_rate_limited`, `http_unavailable`, `freshness_monitor`, `db_closed_port`,
  `s3_slowdown` and the other tasks declared safe in [`job_outputs.yaml`](job_outputs.yaml) are
  re-run after the task's `retry_delay`.
- `stuck_job` and `slow_job` are not in `job_outputs.yaml` on purpose: a job whose output is
  not declared gets no re-run of the remediator's own; its Airflow retries follow unless there
  is evidence against running it again.
- `demo_retries_zero.managed_503` has no retries and is re-run by the side judge (the DAG's
  tasks named `managed_*` opted in); `unmanaged_503` is told about and not re-run.

## Real and simulated

Most failures are real (a closed port, a wrong password, a 429 and a 503, a missing bucket and
table, an executor out of memory, an executor larger than the worker). A few are raised by the
sample task with the library's own message, because a stack this small cannot produce them: a
database deadlock, S3 `SlowDown`, an expired catalog token, a catalog commit conflict, a
remote command's exit status and an SSH key refusal. Each task's docstring says which.

## Settings this demo changes

- every `retry_after` wait is 10 s in this ledger (`init.sh`), which counts for the side judge
  and a commit conflict;
- `REMEDIATOR_TRIP_JOBS=100` and `REMEDIATOR_BUDGET_DAG_RERUNS_PER_HOUR=60`: a dozen jobs fail at
  once on purpose, which would otherwise trip the [circuit breaker](../../docs/safety-limits.md);
- `REMEDIATOR_HANG_IDLE_S=45`; the default is 600.

## Stop and remove everything

```sh
docker compose down -v
docker image rm remediator-standalone-airflow:local remediator-standalone-spark:local
```

removes the containers, the volumes and the two images this stack built. Images pulled from
a registry (Airflow, Spark, Postgres, the catalog, the storage) stay until you remove them
too (`docker image rm`).
