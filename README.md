# job-remediator

Classifies why a job failed, changes the one setting that matches the cause, and re-runs
it. Today it handles Spark jobs on Kubernetes (spark-operator) scheduled by Airflow.

> Experimental. Runs on a local k3d cluster; not run in production yet.

## Why

A batch job fails at 3 a.m. Nobody looks at it until morning. Then someone reads the
driver log, guesses, and doubles the memory. If the guess was wrong, the job fails again;
if it was right, the job now holds more memory than it needs.

Most of these failures have a known cause and a known fix. This project makes that
decision from the evidence the failure leaves behind, and records every failure and fix
so later decisions can build on them.

## How it works

```mermaid
flowchart LR
  S["Scheduler<br/>(Airflow)"] <-->|run identity ⇄ settings, decision| AD[adapter]
  AD <--> C["core<br/>judge · overrides · stop"]
  C <--> J["job type<br/>(Spark)"]
  J -->|CR · pods · log · History Server| K["Spark job<br/>(cluster)"]
  C <--> F[("Postgres<br/>ops")]
```

1. **Collect** signals from outside the job: the `SparkApplication` CR, pod exit codes
   (137 vs 52), the driver log, and the Spark History Server.
2. **Classify** the failure into an error type.
3. **Change one setting by one step**, following rules stored in Postgres.
4. **Re-run** through Airflow's `retry_policy`. The next attempt applies every setting
   changed so far, not only the last one.
5. **Stop** when configuration cannot fix it, the setting reached its ceiling, the same
   suggestion comes back, or the new value would not fit on any node.
6. **Keep what worked.** When a run succeeds, the settings it changed are marked verified
   and later runs of that job start with them. Settings from a run that stopped are not
   carried over.

Every failure, its evidence and the outcome of each attempt are stored, so a change to the
classifier can be replayed against past failures (`make reclassify`).

### Three parts

| Part | Knows about | Code |
|---|---|---|
| **Core** | attempts, rules, overrides, stop conditions | `core.py`, `rules.py`, `ledger.py` |
| **Job type** | where a failed job's evidence is and how to classify it | `jobtypes/spark/` |
| **Scheduler adapter** | how the scheduler names a run and asks "retry?" | `adapters/airflow*.py` |

The core identifies an attempt by `RunIdentity(job, run_key, attempt)` and offers three
calls. An adapter only translates:

```python
settings = core.overrides_for(run)            # before submitting: {target_path: value}
core.record_attempt(run, settings, succeeded) # after the attempt ended
decision = core.judge(run)                    # after a failure: retry or stop, and why
```

Spark and Airflow are the only job type and adapter today. Another scheduler needs a new
adapter; another kind of job needs a new job type (`jobtypes.JobType`) plus its own rows
in `error_types` and `remediation_rules`.

## What it handles

| Error type | Evidence | Setting changed |
|---|---|---|
| `heap` | executor exit 52, OutOfMemoryError | `executor.memory` ↑ |
| `jvm_overhead` | executor OOMKilled (137), no Python in the plan | `executor.memoryOverhead` ↑ |
| `python_mem` | Python MemoryError, or OOMKilled with a Python operator | `pyspark.memory` ↑ or Arrow batch size ↓ |
| `driver` | broadcast build failed, `maxResultSize` exceeded | `driver.memory` ↑ |
| `jdbc_partition` | failed stage has one task and a JDBC scan | JDBC partition count ↑ |
| `skew_partition` | executor exit 52, large task max/median spread with spill | `spark.sql.shuffle.partitions` ↑ |
| `non_resource` | ANSI error class, `AnalysisException`, … | none — not retried |

14 error types and 15 rules in total; see [`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql).
Rules live in Postgres, not in code:

```sql
UPDATE remediation_rules SET steps = '["512m","1g","2g"]' WHERE error_code = 'heap';
```

## Quick start

Requires Docker (~8 GiB for containers), k3d 5.9+, kubectl, helm and Python 3.13.

```sh
cp .env.example .env
make up                 # k3d cluster, MinIO, Postgres, spark-operator, History Server

python3.13 -m venv .venv
.venv/bin/pip install "apache-airflow[cncf-kubernetes,postgres]==3.3.2" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.13.txt"
.venv/bin/pip install duckdb pytest
make airflow-up         # Airflow UI at http://localhost:8081
make data               # TPC-DS (SF=1) and synthetic source data
```

Trigger one of the failure-reproduction DAGs:

```sh
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_udf_oom_killed
```

Full Airflow setup: [`infra/airflow/README.md`](infra/airflow/README.md). `make help` lists
every target.

The cluster context, History Server URL and ops database address default to the local
stack. To point elsewhere, set the `REMEDIATOR_*` variables listed in
[`.env.example`](.env.example).

## Tests

```sh
make test
```

The tests need no cluster and no database. They classify stored evidence (JSON fixtures in
the collector's output shape, one per failure-reproduction job), check the rule and stop
logic, and play whole runs through the core. The SQL itself is tested only when
`REMEDIATOR_TEST_DSN` points at a Postgres (see `tests/test_ledger_db.py`).

## Roadmap

- [x] Split a scheduler-independent core (collect → classify → rules → stop → history)
      from scheduler adapters
- [ ] More scheduler adapters, such as Dagster, Argo or Prefect (Airflow is the only one)
- [ ] More job types: collectors and levers for other jobs (Kubernetes pods, SQL
      engines, external sources). The plugin boundary exists; Spark is the only plugin
- [ ] Attach to every Airflow task through a cluster policy, with no DAG changes
- [ ] Streaming jobs (Spark Structured Streaming, Flink): detect lag before failure and
      restart from the checkpoint
- [ ] Use history further: a value that fixed a job is already kept for its later runs;
      next, learn from fixes of similar jobs
- [ ] Hand failures no rule matches to an AI agent, suggest-only at first
- [ ] Build a knowledge graph of failures, causes, fixes and outcomes

## Limitations

- Only Spark on Kubernetes (spark-operator) and Airflow are supported.
- Batch only. Rows carry `job_kind` (`batch` or `streaming`), but nothing handles
  streaming jobs yet.
- A verified setting stays applied until someone folds it into the job and deletes the
  row from `job_overrides`. There is no expiry and no command for it yet.
- The node-capacity check covers executor memory only, not the driver.
- Collection uses `kubectl` and the History Server REST API from where the scheduler
  runs; both must be reachable from there.
- Tested end to end only against the six failure-reproduction jobs in [`faults/`](faults/).

## Project structure

```
remediator/
  core.py         RunIdentity, judge, overrides_for, record_attempt, stop conditions
  rules.py        rule engine: one lever, one step
  ledger.py       all SQL: failures, runs, job_overrides
  config.py       settings from the environment
  cli.py          collect / classify / reclassify / judge
  jobtypes/       job-type boundary; spark/ = collector, classifier, capacity check
  adapters/       scheduler adapters; airflow.py, airflow_spark.py
dags/           Airflow DAGs — one per job
tests/          unit tests and JSON fixtures
infra/          cluster, manifests, SQL schema and migration, Airflow setup
images/spark/   Spark image
faults/         failure-reproduction jobs and their settings
data/           source data generation (DuckDB)
```

## Versions

| Component | Version |
|---|---|
| Spark | 4.1.4 |
| Airflow | 3.3.2 |
| apache-airflow-providers-cncf-kubernetes | 10.22.0 |
| kubeflow spark-operator | chart 2.5.2 |
| k3s / k3d | v1.34.12-k3s1 / 5.9.0 |
| PostgreSQL | 18 (cluster) / 16.15 (Airflow metadata) |
| Python | 3.13.13 |

## License

[Apache License 2.0](LICENSE)
