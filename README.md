# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

Classifies why a job failed and decides what to do about it: change the one setting that
matches the cause and re-run, re-run as-is (now or after a delay), or stop and leave it
for a human. A job that does not fail but hangs past its deadline is judged the same
way, from what it was doing, and stopped. Today it handles Spark jobs on Kubernetes
(spark-operator) scheduled by Airflow, and plain Airflow tasks from their task logs.

> Experimental. Runs on a local k3d cluster; not run in production yet.

## Try it in 5 minutes

No cluster, no Postgres, no API key and no network. Python 3.10 or newer:

```sh
git clone https://github.com/DE-Dobby/job-remediator && cd job-remediator
pip install .
remediator demo
```

It judges three bundled sample failures with the real classifier and rules (about a
second after the install) and prints what was detected, the evidence, the decision and
why:

```text
[1/3] orders_enrich: a config change is applied
  detected : driver / broadcast_build
  evidence : org.apache.spark.sql.errors.SparkOutOfMemoryError: Not enough memory to build and
             broadcast the table to all worker nodes. As a...
  output   : lake.sales.orders_enriched rerun_safe=yes
  decision : adjust driver.memory 1g -> 1536m, then re-run
...
[2/3] orders_compact: a delayed re-run
  detected : s3_slowdown / throttled_503
  decision : re-run as-is after 120s
...
[3/3] orders_daily: a re-run blocked: it could write twice
  detected : commit_conflict / commit_failed
  output   : lake.sales.orders rerun_safe=no
  decision : escalate (no re-run)
  reason   : re-run refused: an output of this job is declared rerun_safe=no and commit_conflict may
             have left a partial write: ...
```

This is a simulation on recorded evidence: nothing is submitted, stored or re-run. The
full walkthrough on a local cluster follows below.

## Why

A batch job fails at 3 a.m. Nobody looks at it until morning. Then someone reads the
driver log, guesses, and doubles the memory. If the guess was wrong, the job fails again;
if it was right, the job now holds more memory than it needs.

Many of these failures have a known cause and a known response, and not all of them are
configuration problems: a commit lost to a concurrent writer only needs a re-run, an
upstream partition that has not landed needs a wait, a missing class needs a person.
This project makes that decision from the evidence the failure leaves behind, and
records every failure and decision so later ones can build on them.

## How it works

```mermaid
flowchart LR
  S["Scheduler<br/>(Airflow)"] <-->|run identity ⇄ settings, decision| AD[adapter]
  AD <--> C["core<br/>judge · overrides · stop"]
  C <--> J["job type<br/>(Spark)"]
  J -->|CR · pods · log · History Server| K["Spark job<br/>(cluster)"]
  C <--> F[("Postgres<br/>ops")]
```

1. **Collect** signals from outside the job: the `SparkApplication` CR, pod exit codes,
   the driver log, the Spark History Server, or an Airflow task log.
2. **Classify** the failure into an error type.
3. **Decide** by the rule stored in Postgres for that error type:

   | Action | What happens |
   |---|---|
   | `adjust` | one setting moves one step, then the job re-runs |
   | `retry` | the job re-runs as-is |
   | `retry_after` | the job re-runs as-is after a delay |
   | `escalate` | no re-run; the failure is marked for a human |

4. **Re-run** through Airflow's `retry_policy`, with every setting changed so far.
5. **Stop** (`escalate`) when the attempts are used up, the setting reached its ceiling,
   the value would fit on no node, the same failure keeps recurring, or the job's
   outputs are declared unsafe to write twice.
6. **Keep what worked.** Settings of a run that succeeded are applied to later runs of
   that job, and tried one step lower again after a while
   (`remediator overrides list` shows them).

The cluster is read through the Kubernetes API (kubeconfig or in-cluster, several
namespaces, the RBAC role in [`infra/rbac`](infra/rbac/remediator.yaml)), and
`remediator cleanup` deletes the SparkApplications and pods of judged attempts past a
retention: [docs/kubernetes.md](docs/kubernetes.md).

Every failure, its evidence and the decision are stored in Postgres, so a classifier
change can be replayed against past failures (`make reclassify`) and the failures
waiting for a human are one query (`make failures`). Details:
[docs/how-it-works.md](docs/how-it-works.md).

## What it handles

42 error types and 47 rules. Rules are rows in Postgres, not code.

| Group | Examples | Typical action |
|---|---|---|
| Memory and shuffle shape | `python_mem`, `jvm_overhead`, `driver`, `heap`, `skew_partition`, `jdbc_partition` | `adjust` one setting |
| Transient | `commit_conflict`, `source_missing`, `s3_slowdown`, `quota_exceeded`, `pod_evicted`, `network_transient` | `retry` or `retry_after` |
| Needs a person | `non_resource`, `dependency_missing`, `data_format`, `image_pull`, `commit_state_unknown`, `unknown` | `escalate` |
| Plain Airflow tasks | `permission_denied`, `service_unreachable`, `http_read_timeout`, `freshness_not_met`, `validation_failed`, `upstream_failure_reported`, `remote_command_failed`, `task_timeout` | `escalate` or `retry_after` |
| Hangs (timed-out attempts) | `hang_no_executors`, `hang_stuck_stage`, `hang_stuck_commit`, `timeout_unknown` | re-run once, or `escalate` |

The memory types, `commit_conflict` and two hang types were reproduced on a cluster with
the twelve jobs in [`faults/`](faults/); most of the others are detected by name and
were not. The full tables, with the evidence for each type and what was reproduced, are
in [docs/failure-types.md](docs/failure-types.md).

Before any re-run, the job's declared outputs are checked: a job declared unsafe to run
twice, or not declared at all, is escalated instead (set `REMEDIATOR_RERUN_UNKNOWN=allow`
to re-run undeclared jobs), unless the failed attempt shows it had not reached its write
(it never started, or it failed before its write stage), or, for an Iceberg table
declared `commit_check: iceberg`, the table's catalog holds no snapshot the attempt
committed ([docs/rerun-safety.md](docs/rerun-safety.md)).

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

Trigger one of the failure-reproduction DAGs, then look at what was decided:

```sh
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_udf_oom_killed
make failures
```

The cluster keeps its data (Postgres with the ledger, MinIO, jars) outside the checkout,
in `~/.local/share/job-remediator/k3d-data`; `REMEDIATOR_DATA_DIR` moves it, and
`make down` leaves it in place. Keep the filled-in `.env` next to it, as
`~/.local/share/job-remediator/stack.env`, and link it into each checkout
(`ln -s ~/.local/share/job-remediator/stack.env .env`): the credentials then outlive a
checkout the same way the data does.

`make help` lists every target and `make test` runs the tests (no cluster needed). Full
Airflow setup: [`infra/airflow/README.md`](infra/airflow/README.md). The other
reproduction jobs, including the commit conflict and the hangs:
[docs/reproduction-jobs.md](docs/reproduction-jobs.md).

### Only the package

To use it against your own Postgres, without the local stack (Python 3.10+):

```sh
python3 -m venv .venv && .venv/bin/pip install .
export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
.venv/bin/remediator db-init --create-db    # schema, migrations and seed; safe to run again
```

Extras, upgrades and what `db-init` does: [docs/install.md](docs/install.md).

## Attaching it to Airflow

| Way | What it covers | DAG change |
|---|---|---|
| `RemediatedSparkJob` with `retry_policy=Remediate(...)` | SparkApplications: full evidence, settings adjusted, hung jobs stopped | yes ([`dags/spark_jobs.py`](dags/spark_jobs.py)) |
| `remediator spark-submit` | a task that runs `spark-submit` itself (Standalone, `local[N]`, YARN): settings adjusted and kept | the spark-submit call |
| Cluster policy | any task, judged from its task log; re-run as-is, later, or stopped | no |
| `observe` command | past failures in task logs; records what the rules would decide | no |

The cluster policy is off by default. Set `REMEDIATOR_POLICY=observe` (record only) or
`act` (follow the decision), then opt tasks in with the DAG tag `remediator` or with
`REMEDIATOR_POLICY_INCLUDE` patterns:

```sh
export REMEDIATOR_POLICY=observe REMEDIATOR_POLICY_INCLUDE='etl_*'
make airflow-up
```

How to enable it elsewhere, what each mode changes and what it cannot do:
[docs/airflow.md](docs/airflow.md).

## Configuration

- **Environment**: the cluster context, History Server URL and ops database address
  default to the local stack. Every `REMEDIATOR_*` variable is listed in
  [`.env.example`](.env.example).
- **Rules**: `error_types` and `remediation_rules` in Postgres, seeded from
  [`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql). Change steps, delays or
  actions with an `UPDATE`.
- **Declared outputs**: [`config/job_outputs.yaml`](config/job_outputs.yaml) says which
  tables a job writes and whether a re-run is safe; load it with `make outputs`. A job
  that is not declared re-run safe is **held for a human, not re-run**; the same goes
  when judging fails. `REMEDIATOR_RERUN_UNKNOWN=allow` opts back in
  ([docs/rerun-safety.md](docs/rerun-safety.md#the-default-is-to-hold)).

## Roadmap

Done:

- [x] Scheduler-independent core (collect → classify → rules → stop → history) with
      scheduler adapters and job types as plugins
- [x] Hang detection: a job past its `execution_timeout` is judged from the live job
      and stopped before any re-run
- [x] Re-run safety: declared outputs are checked before every re-run; a job declared
      unsafe is still re-run when the attempt had not reached its write, or when the
      built-in Iceberg `commit_check` finds no snapshot of the attempt in the catalog
- [x] Cluster policy: attach to Airflow tasks with no DAG changes (`observe` or `act`)
- [x] First version of the knowledge graph ([docs/ontology.md](docs/ontology.md),
      section 8) as ledger tables: identity, one decision per failure with its outcome,
      incidents, and a model (Jev) scoring candidates in shadow mode

Next:

- [ ] Policy: Spark evidence for a Spark task it covers (find the job a foreign operator
      submitted), and choosing the job type per task
- [ ] Hangs: reproduce `hang_stuck_commit` and `timeout_unknown` on the cluster and set
      `REMEDIATOR_HANG_IDLE_S` and the rules from it; a deadline that does not end the
      task (an SLA or deadline alert); a lever for a stuck task (speculation) where the
      output allows it; a job left running by a worker that died
- [ ] Re-run safety: run the Iceberg `commit_check` against a REST catalog (Polaris) and
      through a whole judgment on the cluster
- [ ] Graph: run against the live Jev API, collect outcomes and human labels, set
      thresholds from them and open `suggest` mode for one error type. Later: lineage
      read from the jobs, upstream and infrastructure incidents, `auto` mode
- [ ] Use history further: a value that fixed a job is kept for its later runs; next,
      learn from fixes of similar jobs
- [x] A small classifier trained on the ledger, shadow only (`REMEDIATOR_MODEL=shadow`, `remediator model train`)
- [ ] Hand failures no rule matches (`unknown`) to a model, suggest-only at first
- [ ] More scheduler adapters (Dagster, Argo, Prefect) and job types (Kubernetes pods,
      SQL engines, external sources)
- [ ] Streaming jobs (Spark Structured Streaming, Flink): detect lag before failure and
      restart from the checkpoint

## Documentation

| Document | What is in it |
|---|---|
| [install.md](docs/install.md) | installing with pip, the `remediator` command, creating or upgrading a ledger |
| [how-it-works.md](docs/how-it-works.md) | the decision flow, stop conditions, what is recorded, the core API, project structure |
| [failure-types.md](docs/failure-types.md) | every error type, its evidence and its action |
| [rerun-safety.md](docs/rerun-safety.md) | when a re-run is refused |
| [hangs.md](docs/hangs.md) | how a job that hangs is detected, read and stopped |
| [airflow.md](docs/airflow.md) | the cluster policy, `remediator spark-submit`, task-log collection, `observe` |
| [jev.md](docs/jev.md) | the model scoring candidates in shadow mode, and what is sent to it |
| [advice.md](docs/advice.md) | optional advice from a chat model on escalation, and what is sent to it |
| [reproduction-jobs.md](docs/reproduction-jobs.md) | the jobs in `faults/` and what they did on the cluster |
| [testing.md](docs/testing.md) | tests, fixtures and CI |
| [limitations.md](docs/limitations.md) | what it does not do and what was never verified |
| [ontology.md](docs/ontology.md) | the design of the knowledge graph |
| [classifier.md](docs/classifier.md) | a small model trained on the ledger: design, and its shadow-only first version |

## Versions

| Component | Version |
|---|---|
| Spark | 4.1.4 |
| Iceberg (commit-conflict jobs only) | 1.12.0 (`iceberg-spark-runtime-4.1_2.13`) |
| Airflow | 3.3.2 (the local stack); 3.3 and 3.4 supported ([docs/install.md](docs/install.md#supported-airflow-versions)) |
| apache-airflow-providers-cncf-kubernetes | 10.22.0 |
| kubeflow spark-operator | chart 2.5.2 |
| k3s / k3d | v1.34.12-k3s1 / 5.9.0 |
| PostgreSQL | 18 (cluster) / 16.15 (Airflow metadata) |
| Python | 3.13.13 |

## License

[Apache License 2.0](LICENSE)
