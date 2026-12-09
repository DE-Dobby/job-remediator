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
  A["Airflow<br/>(host)"] -->|creates CR| B[spark-operator]
  B --> C["Spark job<br/>(cluster)"]
  C -->|FAILED| D[collector]
  D -->|CR · pods · log · History Server| E[classifier]
  E -->|one lever, one step| F[("Postgres<br/>ops")]
  F -->|override| A
```

1. **Collect** signals from outside the job: the `SparkApplication` CR, pod exit codes
   (137 vs 52), the driver log, and the Spark History Server.
2. **Classify** the failure into an error type.
3. **Change one setting by one step**, following rules stored in Postgres.
4. **Re-run** through Airflow's `retry_policy`.
5. **Stop** when configuration cannot fix it, the setting reached its ceiling, the same
   suggestion comes back, or the new value would not fit on any node.

Every failure, its evidence and the outcome of each attempt are stored, so a change to the
classifier can be replayed against past failures (`make reclassify`).

## What it handles

| Error type | Evidence | Setting changed |
|---|---|---|
| `heap` | executor exit 52, OutOfMemoryError | `executor.memory` ↑ |
| `jvm_overhead` | executor OOMKilled (137), no Python in the plan | `executor.memoryOverhead` ↑ |
| `python_mem` | Python MemoryError, or OOMKilled with a Python operator | `pyspark.memory` ↑ or Arrow batch size ↓ |
| `driver` | broadcast build failed, `maxResultSize` exceeded | `driver.memory` ↑ |
| `jdbc_partition` | failed stage has one task and a JDBC scan | JDBC partition count ↑ |
| `skew_partition` | large task max/median spread with spill | `spark.sql.shuffle.partitions` ↑ |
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
.venv/bin/pip install duckdb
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

## Roadmap

- [ ] Split a scheduler-independent core (collect → classify → rules → stop → history)
      from scheduler adapters: Airflow first, then others such as Dagster, Argo or Prefect
- [ ] Pluggable job types: add collectors and levers for other jobs (Kubernetes pods, SQL
      engines, external sources)
- [ ] Attach to every Airflow task through a cluster policy, with no DAG changes
- [ ] Streaming jobs (Spark Structured Streaming, Flink): detect lag before failure and
      restart from the checkpoint
- [ ] Use history: try the value that fixed the same job before
- [ ] Hand failures no rule matches to an AI agent, suggest-only at first
- [ ] Build a knowledge graph of failures, causes, fixes and outcomes

## Limitations

- Cluster context, History Server and database addresses are fixed for the local setup.
- Only one override per job is kept; a second lever replaces the first.
- Tested only against the six failure-reproduction jobs in [`faults/`](faults/).

## Project structure

```
remediator/     collector, classifier, judgment
dags/           Airflow DAGs — one per job
infra/          cluster, manifests, SQL schema, Airflow setup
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
