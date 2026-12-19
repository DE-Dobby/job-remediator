# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

When a batch job fails, job-remediator decides whether it is safe to run it again, and
if it is, fixes the cause and runs it: it changes the one setting that matches the
failure (more memory, more partitions), or re-runs as-is, now or after a delay. It
never re-runs a job that may already have written its output; that failure is left for a
person, with the evidence. A job that hangs past its deadline is judged the same way and
stopped.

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
setup on a local cluster is in [docs/install.md](docs/install.md#the-local-k3d-stack).

## What it supports

| Job | How it is read | How it is attached |
|---|---|---|
| Spark on Kubernetes (spark-operator) | `SparkApplication`, pods, driver log, History Server | `RemediatedSparkJob` in Airflow: full evidence, settings adjusted, hung jobs stopped |
| `spark-submit` run by an Airflow task | the task log, plus what the wrapper records | `remediator spark-submit` wraps the call: settings adjusted and kept (Standalone, `local[N]`, YARN) |
| Plain Airflow tasks | the task log | the cluster policy, with no DAG changes: re-run as-is, later, or stopped |

Airflow 3.3 and 3.4 (the retry policy needs 3.3). 48 error types and 53 rules.

It does not handle streaming jobs, schedulers other than Airflow, or job types other
than Spark and Airflow tasks. It was not run against a real YARN or Standalone cluster,
and most error types are detected by name and were never produced on a cluster. What is
and is not verified: [docs/limitations.md](docs/limitations.md).

## How it decides

```mermaid
flowchart LR
  S["Scheduler<br/>(Airflow)"] <-->|run identity ⇄ settings, decision| AD[adapter]
  AD <--> C["core<br/>judge · overrides · stop"]
  C <--> J["job type<br/>(Spark)"]
  J -->|CR · pods · log · History Server| K["Spark job<br/>(cluster)"]
  C <--> F[("Postgres<br/>ledger")]
```

1. **Rules.** Signals from outside the job (the `SparkApplication`, pod exit codes, the
   driver or task log, the History Server) give an error type, and the rule stored in
   Postgres for that type gives the action:

   | Action | What happens |
   |---|---|
   | `adjust` | one setting moves one step, then the job re-runs |
   | `retry` | the job re-runs as-is |
   | `retry_after` | the job re-runs as-is after a delay |
   | `escalate` | no re-run; the failure is marked for a human |


2. **Judges, optional.** Up to three models can score the candidates: Jev (an external
   service), a language model you run locally through Ollama, and a small classifier
   trained on the ledger. All run in **shadow** by default: their scores are stored and
   compared with what happened, and decide nothing until you promote one for an error
   type: `remediator policy set <type> --mode suggest` lets a judge escalate a re-run it
   rejects (it can only make a decision more careful); `--mode auto` is refused until
   `remediator policy check` shows enough replayed decisions and no unsafe allow
   ([docs/judges.md](docs/judges.md#promoting-a-judge-shadow-suggest-auto),
   [docs/jev.md](docs/jev.md),
   [docs/classifier.md](docs/classifier.md)). A chat model can add advice on an escalated
   failure, never a decision ([docs/advice.md](docs/advice.md)).
3. **Human.** `escalate` fails the task with the reason, marks the failure in the
   ledger (`make failures` lists them) and tells a person: a log line, and Slack or a
   webhook when configured, one message per failure and one per incident, with the
   reason, the evidence and a next step ([docs/notify.md](docs/notify.md),
   `remediator notify test`).

Safety defaults:

- **A re-run nobody declared safe is held, not made.** Before any re-run the job's
  declared outputs ([`config/job_outputs.yaml`](config/job_outputs.yaml), `make outputs`)
  are checked: a job declared unsafe to run twice, or not declared at all, is escalated
  after a failure that may have left a write (`REMEDIATOR_RERUN_UNKNOWN=allow` opts
  back in). It is still re-run when the attempt cannot have written (it never started,
  or failed before its write stage) or, for an Iceberg table declared
  `commit_check: iceberg`, when the catalog holds no snapshot the attempt committed
  ([docs/rerun-safety.md](docs/rerun-safety.md)).
- **It stops** when the attempts are used up, a setting reached its ceiling, the value
  would fit on no node, or the same failure keeps recurring.
- **The cluster policy is off by default**, and `observe` mode only records what the
  rules would decide.
- **Settings that worked are kept** for later runs of that job and tried one step lower
  after a while (`remediator overrides list`).

Every failure, its evidence and the decision are stored in Postgres, so a classifier
change can be replayed against past failures (`make reclassify`). The error types, by
group; the full tables are in [docs/failure-types.md](docs/failure-types.md):

| Group | Examples | Typical action |
|---|---|---|
| Memory and shuffle shape | `python_mem`, `jvm_overhead`, `driver`, `heap`, `skew_partition`, `jdbc_partition` | `adjust` one setting |
| Transient | `commit_conflict`, `source_missing`, `s3_slowdown`, `quota_exceeded`, `pod_evicted`, `network_transient` | `retry` or `retry_after` |
| Needs a person | `non_resource`, `dependency_missing`, `data_format`, `image_pull`, `commit_state_unknown`, `unknown` | `escalate` |
| Plain Airflow tasks | `permission_denied`, `service_unreachable`, `http_read_timeout`, `freshness_not_met`, `validation_failed`, `upstream_failure_reported`, `remote_command_failed`, `task_timeout` | `escalate` or `retry_after` |
| Hangs (timed-out attempts) | `hang_no_executors`, `hang_stuck_stage`, `hang_stuck_commit`, `timeout_unknown` | re-run once, or `escalate` |

## The knowledge graph

Failures are judged one at a time, but their causes are often shared: one table with several
writers, a late upstream job, a catalog that is down. The graph records, while each failure
is judged, which tables a job reads and writes, which catalog, object store and node it
used and what it waits for, and asks six questions about them
([docs/ontology.md](docs/ontology.md), section 1). It can only add caution: an escalation
when an upstream run failed, a bounded wait when a shared resource is failing, one incident
and one alert for an outage.

```sh
remediator graph demo --dsn "host=localhost user=postgres"   # a scratch schema, dropped after
remediator graph ask q3 --failure 42
remediator graph export --format html --out graph.html
```

The demo replays a synthetic scenario through the real judgment code and needs a Postgres
you may create a schema in; with `JEV_API_KEY` set it also shows live Jev scores next to the
rule's decision. It shows what the code does; it is not evidence that it helps in
production ([limitations](docs/limitations.md#the-graph)).

## Exception to fix catalog

The graph also holds a catalog of exceptions that the software in the stack can raise, each
linked to candidate fixes and to the page it comes from (the source at a pinned version, or
the documentation). Ask it what to do about a failure or a name:

```sh
remediator graph load-exceptions --projects $D/projects --corpus $D/corpus   # once; $D: see docs/evaluation.md
remediator graph ask fixes --failure 42
remediator graph ask fixes --exception AGGREGATE_OUT_OF_MEMORY
remediator graph exception-coverage
```

- **Provenance** on every entry: `source-backed`, `codex-reviewed` (a second reader checked
  it against a source), `agent-judged`, `needs-evidence` or `learned-from-resolution`.
  Entries nobody could settle only escalate.
- **No fix says "safe to re-run".** A fix is `conditional`, `unsafe` or `n/a`; a catalog
  entry never turns a re-run on by itself.
- **Covered**: Spark error conditions, Iceberg (Java, Rust, REST spec), PyIceberg, Airflow
  and its providers, Hadoop/S3A and the JVM, Python, Kubernetes, Docker, Spark Standalone
  and spark-operator, S3, SeaweedFS, Polaris, PostgreSQL with psycopg and SQLAlchemy,
  StarRocks with PyMySQL, Keycloak, boto3, requests/urllib3, paramiko, the AWS SDK v2,
  pyarrow, s3fs, OpenDAL, Paimon, Lance, NGINX, OAuth2 Proxy, FastAPI/Uvicorn,
  Prometheus, Grafana, Vector and Superset.
- **Static, not run.** The catalog was read from sources and documentation, and checked
  by a second reader, not reproduced on a cluster. Where the cause is not known from the
  name alone (for example a Spark "out of memory" condition that does not say heap or
  native memory) the entry escalates.

Details and the graph model: [docs/ontology.md](docs/ontology.md), section 10;
the entries and how they were judged: [docs/evaluation.md](docs/evaluation.md).

## New errors and what a person did about them

The catalog is a snapshot. A failure that no catalogued exception explains becomes a
*candidate* (a normalised template, first and last seen, a count, example failures). When
a person fixes one, the fix is recorded and can become a catalog entry after approval:

```sh
remediator errors new --since 3d                       # candidates
remediator resolve 42 --action config_change --key executor.memory --old 4g --new 8g
remediator errors promote --exception 7                # waits for approval
remediator errors promote --approve 7                  # or --reject 7
remediator export training --since 7d --out resolutions.jsonl
```

A promoted entry is context for the next person; it does not turn on a re-run. The training
export holds an allow-listed error context, the chosen fix and whether the next run
succeeded: no job, run, pod or user names, no configuration, no raw log. Everything stored
or exported for this goes through `remediator/redact.py` first (credentials in URLs and
connection strings, tokens, keys, e-mail and IP addresses, host names). Redaction is by
pattern and not a guarantee: the original text stays in the ledger and is never exported.
See [docs/ontology.md](docs/ontology.md), section 11.

## Evaluating on public data

`remediator eval public` runs the same classifier and rules over failures that other people
recorded (Hadoop, Philly and Google cluster traces, Loghub-2.0, GitHub Actions runs, a
corpus of Stack Overflow, JIRA and GitHub reports) and over what each project says it can
throw. It runs offline and writes nothing. No dataset is in this repository: the fetch
commands, licences, splits (each source has its own held-out slice) and how to read every
number are in [docs/evaluation.md](docs/evaluation.md).

```sh
remediator eval public --dataset catalog --path $D/projects
remediator eval public --dataset loghub-hadoop --path $D/loghub-hadoop --split dev
```

## Install and use

Python 3.10 or newer, from a checkout (it is not on PyPI):

```sh
pip install .                                  # the core, the collectors and the `remediator` command
export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
remediator db-init --create-db                 # the ledger: schema, migrations, seed; safe to run again
```

Extras for Airflow, Kubernetes, the classifier and Iceberg, the supported Airflow
versions and the full local k3d setup (cluster, MinIO, Postgres, spark-operator,
Airflow, the reproduction DAGs) are in [docs/install.md](docs/install.md). `make help`
lists every Makefile target and `make test` runs the tests (no cluster needed).

### Attaching it to Airflow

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

### Configuration

- **Environment**: the cluster context, History Server URL and ops database address
  default to the local stack. Every `REMEDIATOR_*` variable is listed in
  [`.env.example`](.env.example).
- **Rules**: `error_types` and `remediation_rules` in Postgres, seeded from
  [`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql). Change steps, delays or
  actions with an `UPDATE`.
- **Declared outputs**: [`config/job_outputs.yaml`](config/job_outputs.yaml), loaded
  with `make outputs`.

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
- [x] The graph layer on top of it (section 8.1): lineage written at judgment time, the
      six questions as code, an upstream failure or a shared outage changing a decision
      towards caution, an export and a synthetic demo
- [x] `remediator spark-submit`: settings adjusted and kept for a task that runs
      `spark-submit` itself
- [x] Airflow 3.3 and 3.4, both tested in CI
- [x] A small classifier trained on the ledger (`REMEDIATOR_MODEL=shadow`,
      `remediator model train`); it scores in shadow, and acts only through a policy
- [x] Notifications on escalation, a held re-run and an incident: log, Slack, signed
      webhook; deduplicated and recorded (`remediator notify test`)
- [x] Judge promotion path: `remediator policy show|set|check|history|rollback`, `suggest`
      as a one-way gate, `auto` only after a replay passes
- [x] A local language-model judge (Ollama), shadow only
- [x] Public evaluation (`remediator eval public`) on traces, logs and a report corpus,
      with a held-out slice per source
- [x] Exception to fix catalog in the graph, cross-checked by a second reader
- [x] New-error inbox, recorded resolutions, promotion with approval, redacted training export

Next:

- [ ] Policy: Spark evidence for a Spark task it covers (find the job a foreign operator
      submitted), and choosing the job type per task
- [ ] Hangs: reproduce `hang_stuck_commit` and `timeout_unknown` on the cluster and set
      `REMEDIATOR_HANG_IDLE_S` and the rules from it; a deadline that does not end the
      task (an SLA or deadline alert); a lever for a stuck task (speculation) where the
      output allows it; a job left running by a worker that died
- [ ] Re-run safety: run the Iceberg `commit_check` against a REST catalog (Polaris) and
      through a whole judgment on the cluster
- [ ] Graph: collect outcomes and human labels on a real workload, set thresholds from
      them and open `suggest` mode for one error type (`remediator policy`); check the
      plan patterns against a live History Server. Later: `auto` mode on real outcomes
- [ ] Use history further: learn from fixes of similar jobs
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
| [judges.md](docs/judges.md) | the judges (Jev, a local language model, the classifier), promoting one (`remediator policy`) and how to compare them |
| [notify.md](docs/notify.md) | telling a person: Slack, a signed webhook, the log; deduplication, the ledger record, `remediator notify test` |
| [advice.md](docs/advice.md) | optional advice from a chat model on escalation, and what is sent to it |
| [reproduction-jobs.md](docs/reproduction-jobs.md) | the jobs in `faults/` and what they did on the cluster |
| [testing.md](docs/testing.md) | tests, fixtures and CI |
| [rerun-guarantee.md](docs/rerun-guarantee.md) | at most one re-run per failed attempt: the try-number check, the ledger claim, what is left to a person |
| [safety-limits.md](docs/safety-limits.md) | the kill switch (`pause`/`resume`), global re-run and memory budgets, the automatic trip |
| [limitations.md](docs/limitations.md) | what it does not do and what was never verified |
| [ontology.md](docs/ontology.md) | the design of the knowledge graph, what of it is built (8.1), the exception to fix catalog (10) and new errors (11) |
| [classifier.md](docs/classifier.md) | a small model trained on the ledger: design, and its first version |
| [evaluation.md](docs/evaluation.md) | `remediator eval public`: the datasets and where to fetch them, the catalog and its review, how to read the numbers |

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
