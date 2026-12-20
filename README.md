# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

**When a batch job fails, job-remediator decides whether it is safe to run it again. If it
is, it re-runs it, changing the one setting that matches the failure when there is one;
if it may already have written its output, it leaves the failure to a person, with the
evidence.**

> Pre-release, no tagged version. Tested on a local cluster and on public traces; **not
> run in production** ([what is and is not measured](#what-is-measured-and-what-is-not)).

```mermaid
flowchart LR
  F["a task or Spark job<br/>fails"] --> E["evidence<br/>log · pods · History Server"]
  E --> T["error type<br/>(55 of them)"]
  T --> R["rule<br/>adjust · retry · retry_after · escalate"]
  R --> S{"safety checks<br/>outputs declared safe?<br/>paused? budget left?<br/>already re-run?"}
  S -->|yes| G["re-run<br/>(one setting changed, or as-is)"]
  S -->|no| H["a person is told<br/>reason + evidence"]
```

[Recover missing batches](docs/recovery-flow.md) shows how to find missed
partitions, trace blocked jobs and publish verified replacements with Python
and SQLite. Run `python -m remediator.recovery_example` for an offline example.
The recovery API defaults to read-only inspection.

[Recover missing deliveries automatically](docs/recollection.md) from a scheduled
Python batch. Run `python -m remediator.recollection_example` to compare independent
intake, stored orders and delivery, then refill missing keys from an authorized
archive and verify SQL, CSV, search and daily outputs. A producer-only mode
covers transport loss when independent intake is unavailable.

[Close a daily batch](docs/daily-close.md) with new and corrected dates in
one scheduled call. An optional [independent sender record](docs/intake-witness.md)
helps detect losses before intake. Try `python -m remediator.daily_close_example`.

[Verify a closed producer snapshot](docs/source-completeness.md) before publishing
received rows or computing daily totals. Run `python -m remediator.source_example`
to see a missing order block SQL and CSV until retransmission.

[Resume a daily Python batch](docs/daily.md) with `remediator.daily.run`.
It checks missing dates, repairs approved SQLite detail and totals, and resumes
conditional publication to SQL, CSV and a search index. Run
`python -m remediator.daily_example` after installation. Try the
[opt-in pytest checks](docs/recovery-testing.md) in isolated synthetic stores.

[Review a failure](docs/review.md) explains how to draft output declarations from Spark
logs, declare effects outside Spark, and optionally enable Slack or webhook approvals
and feedback. Run `remediator db-init` and review `external_writes` before upgrading
acting workers. Workers need Airflow API access for the final recheck.

[Plan corrected dates and recover failed partitions](docs/dependency-recovery.md#use-a-date-plan)
walks through orders, refunds, monthly totals and a seven-day window.

## In 30 seconds

No cluster, database, key or network; Python 3.10 or newer:

```sh
git clone https://github.com/DE-Dobby/job-remediator && cd job-remediator
pip install .
remediator diagnose examples/diagnose/ingest.log
remediator diagnose examples/diagnose/failed.log --compare examples/diagnose/previous.log
```

`diagnose` reads a local log or stdin (`-`). It points to evidence, suggests
checks and leaves re-run safety unresolved. Add `--json` for a structured
report. Try the [Python, shell, SQL, service and Spark examples](examples/diagnose/).
For a missing file, [compare a success and consult reviewed delivery cases](docs/casebook.md#compare-a-missing-delivery-with-two-reviewed-cases)
without Airflow, Spark or Iceberg.

To see the decision process, run `remediator demo`. It simulates three recorded
failures with the real classifier and rules. Nothing is submitted or re-run.

```text
[1/3] orders_enrich: a config change is applied
  detected : driver / broadcast_build
  decision : adjust driver.memory 1g -> 2g, then re-run
[2/3] orders_compact: a delayed re-run
  detected : s3_slowdown / throttled_503
  decision : re-run as-is after 120s
[3/3] orders_daily: a re-run blocked: it could write twice
  detected : commit_conflict / commit_failed
  output   : lake.sales.orders rerun_safe=no
  decision : escalate (no re-run)
```

## Check a successful batch

For a single, immutable delivery per day, [verify rows before your existing
writer runs](docs/batch.md). The sender seals the complete input before
transport. The receiver can stop on a mismatch or recover missing keys.

```python
from remediator.batch import Batch

batch = Batch(state_dir, "orders", day, key="id")
batch.seal(original, retain=True)  # Sender, before transport

# Receiver, while holding exclusive ownership of this write
rows = batch.repair(delivery, allowed=may_repair, fenced=still_owner)
write_orders(rows)
```

Use `batch.seal(original)` and `batch.check(delivery)` for verification alone.
Recovery stores row data locally and requires both live permission checks.

The two jobs can [use separate storage](docs/batch.md#separate-storage).
Pass `exchange=call_producer` to the receiver and route its byte requests
to `batch.respond(request, allowed=may_serve)` on the sender. The receiver
fetches a manifest and requests rows only for missing keys. Try
`python -m examples.batch_exchange` from the checkout for a local HTTP example.

Run `python -m remediator.demo.integrity` after installation. The example collects
CSV files into resumable SQLite storage, checks the publication against independent
SQL rows and verifies a separately approved new file. For read-only checks use
`remediator integrity review inventory.json --json`. See the [inventory example,
resume API and recovery conditions](docs/integrity.md).

## Quick start with Airflow (5 minutes, Docker only)

[**docs/quickstart.md**](docs/quickstart.md): Postgres, Airflow 3 and two sample DAGs, one safe
to re-run and one that must not be. You watch it **observe** first (record what it would do,
change nothing), then **act**, with the escalation in the log, then stop it with the kill
switch. The stack is in [`examples/quickstart`](examples/quickstart).

```sh
cd examples/quickstart && docker compose up -d --build
docker compose run --rm remediator doctor      # checks the setup, says how to fix what is wrong
docker compose run --rm remediator report      # what it saw and would do
```

A larger one, for a common small-team setup (Airflow 3.4 with the `LocalExecutor`, Spark
Standalone in client mode, an Iceberg REST catalog on S3-compatible storage, plain tasks
that check, call, copy and wait): [docs/small-team-setup.md](docs/small-team-setup.md) and
[`examples/quickstart-standalone`](examples/quickstart-standalone).

## What it guarantees

Defaults, and where each is described:

- **A re-run nobody declared safe is not made.** Before any re-run the job's declared outputs
  ([`config/job_outputs.yaml`](config/job_outputs.yaml)) are checked. A job declared unsafe to
  run twice, or not declared at all, is escalated after a failure that may have left a write.
  It is still re-run when the attempt cannot have written. [rerun-safety.md](docs/rerun-safety.md)
- **At most one re-run per failed attempt.** A manual clear, a worker restart, two judges or
  the retry policy and the side judge together cannot make it run twice: the task instance's
  try number is checked and the re-run is claimed in the ledger. [rerun-guarantee.md](docs/rerun-guarantee.md)
- **A kill switch and budgets that need no restart.** `remediator pause` stops automatic
  re-runs everywhere, for one DAG or one error type; limits on re-runs and memory per hour and
  day, and an automatic pause when many jobs fail at once, turn a re-run into an escalation
  and tell a person once. [safety-limits.md](docs/safety-limits.md)
- **It starts by watching.** The Airflow policy is off by default and `observe` only records
  what the rules would decide. `remediator report` shows what that would have been before you
  switch to `act`.
- **It stops** when the attempts are used up, a setting reached its ceiling, the value would
  fit on no node, or the same failure keeps recurring.
- **A person is told**, once per failure or incident: a log line, and Slack or a signed
  webhook when configured. [notify.md](docs/notify.md)
- **Optional models only make it more careful.** A judge you promote can escalate a re-run it
  rejects; none can invent a setting or allow what the safety check refused. Secrets (the Jev
  key, Airflow API credentials, webhook URLs) are read from the process environment, never
  from `.env`.

## What it supports, and what it does not

| Job | How it is read | How it is attached |
|---|---|---|
| Spark on Kubernetes (spark-operator) | `SparkApplication`, pods, driver log, History Server | `RemediatedSparkJob` in Airflow: full evidence, settings adjusted, hung jobs stopped |
| `spark-submit` run by an Airflow task | the task log, plus what the wrapper records | `remediator spark-submit` wraps the call: settings adjusted and kept |
| Plain Airflow tasks | the task log | the cluster policy, no DAG changes: re-run as-is, later, or stopped |

Airflow 3.3 and 3.4 (the retry policy needs 3.3). 55 error types and 67 rules
([failure-types.md](docs/failure-types.md)).

**Not supported:** streaming jobs; schedulers other than Airflow; job types other than Spark and
Airflow tasks; Spark outside Kubernetes beyond what `spark-submit` in a task log shows (not run
against a real YARN or Standalone cluster); a person replying to a notification (nothing reads a
reply). A task that words its failure unusually is `unknown` and keeps Airflow's own retries.
[limitations.md](docs/limitations.md)

## What is measured, and what is not

| Measured | Where |
|---|---|
| The classifier and rules on **public** traces and logs other people recorded (Hadoop, Philly, Google cluster 2011, Loghub-2.0, GitHub Actions runs, Stack Overflow/JIRA/GitHub reports): classification against labelled faults, and whether a re-attempt succeeded. Offline, small counts for some sources, each number with its n and interval | [evaluation.md](docs/evaluation.md) |
| Twelve reproduction jobs on a local k3d cluster, end to end through Airflow | [reproduction-jobs.md](docs/reproduction-jobs.md) |
| About 1,500 automated test cases, including a real Postgres, separate processes racing for one re-run, and Airflow 3.3 and 3.4 in CI | [testing.md](docs/testing.md) |

| **Not** measured | |
|---|---|
| Any production workload: how often a re-run helps, how often a rule is wrong, what it saves. There are no production outcomes yet | |
| The delays, retry caps, thresholds and budget limits: they are starting values | [limitations.md](docs/limitations.md) |
| Most error types: only the twelve reproduction jobs were produced on a cluster; the rest are detected by name from source and documentation. Two of the four hang types were never reproduced | [failure-types.md](docs/failure-types.md#detected-by-name), [hangs.md](docs/hangs.md) |
| The judges: Jev and the local model have no outcome-labelled data, and the small classifier has never been trained on a real ledger | [judges.md](docs/judges.md) |
| Slack and webhook delivery: only against a local fake server | [notify.md](docs/notify.md) |

The public evaluation judges every attempt of a trace as safe to re-run and has no ledger, so
it says nothing about the safety check.

## Install

Python 3.10 or newer, from a checkout (it is not on PyPI):

```sh
pip install .                                  # the core, the collectors and the `remediator` command
export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
remediator db-init --create-db                 # the ledger: schema, migrations, seed; safe to run again
remediator doctor                              # what is wrong with the setup, and the fix
```

Extras for Airflow, Kubernetes, the classifier and Iceberg, the supported Airflow versions and
the full local k3d setup are in [docs/install.md](docs/install.md). Upgrading a ledger:
[docs/upgrade.md](docs/upgrade.md). `make help` lists every Makefile target; `make test` runs
the tests (no cluster needed).

### Attaching it to Airflow

| Way | What it covers | DAG change |
|---|---|---|
| Cluster policy | any task, judged from its task log; re-run as-is, later, or stopped | no |
| `RemediatedSparkJob` with `retry_policy=Remediate(...)` | SparkApplications: full evidence, settings adjusted, hung jobs stopped | yes ([`dags/spark_jobs.py`](dags/spark_jobs.py)) |
| `remediator spark-submit` | a task that runs `spark-submit` itself: settings adjusted and kept | the spark-submit call |
| `observe` command | past failures in task logs; records what the rules would decide | no |

Set `REMEDIATOR_POLICY=observe` (record only) or `act` (follow the decision), then opt tasks in
with the DAG tag `remediator` or `REMEDIATOR_POLICY_INCLUDE` patterns. How to enable it and what
each mode changes: [docs/airflow.md](docs/airflow.md).

### Commands you will use

```sh
remediator doctor                       # check the setup
remediator report --days 7              # what it saw and did; jobs without declared outputs
remediator pause [--dag D] [--for 2h]   # the kill switch; remediator resume, remediator paused
remediator overrides list               # settings it changed and kept
remediator notify test                  # try the Slack / webhook channels
remediator draft-outputs --help         # review a Spark event log or plan
remediator review-server --help         # optional approval and feedback forms
remediator policy show                  # judges' modes per error type (advanced)
```

### Configuration

- **Environment**: every `REMEDIATOR_*` variable is listed in [`.env.example`](.env.example) and
  at the top of [`remediator/config.py`](remediator/config.py).
- **Rules**: `error_types` and `remediation_rules` in Postgres, seeded from
  [`infra/sql/02-ops-seed.sql`](infra/sql/02-ops-seed.sql). Change steps, delays or actions with
  an `UPDATE`.
- **Declared outputs**: [`config/job_outputs.yaml`](config/job_outputs.yaml), loaded with
  `remediator declare-outputs`.
- [Verified Spark appends](docs/verification.md) cover lost responses, fenced retries and missing output.

## Advanced

Optional layers on top of the core, none of which can turn on a re-run the rules and the safety
check would refuse: judges (Jev, a local language model, a small classifier, promotable per
error type), the knowledge graph and its ontology, the exception to fix catalog, the new-error
inbox, and the public evaluation. All in [docs/advanced.md](docs/advanced.md).

## Documentation

| Document | What is in it |
|---|---|
| [small-team-setup.md](docs/small-team-setup.md) | what it does for Airflow with `spark-submit` on Spark Standalone, plain tasks, `retries=0` and `execution_timeout`; `examples/quickstart-standalone` runs it |
| [quickstart.md](docs/quickstart.md) | five minutes with Docker: Airflow, the remediator and two sample DAGs; observe, act, notify, the kill switch |
| [install.md](docs/install.md) | installing with pip, the `remediator` command, the local k3d stack |
| [upgrade.md](docs/upgrade.md) | the ledger's migrations, what each is for, how to apply them |
| [how-it-works.md](docs/how-it-works.md) | the decision flow, stop conditions, what is recorded, the core API, project structure |
| [report.md](docs/report.md) | `remediator report` and `remediator doctor` |
| [safety-limits.md](docs/safety-limits.md) | the kill switch (`pause`/`resume`), global re-run and memory budgets, the automatic trip |
| [rerun-safety.md](docs/rerun-safety.md) | when a re-run is refused |
| [rerun-guarantee.md](docs/rerun-guarantee.md) | at most one re-run per failed attempt |
| [notify.md](docs/notify.md) | telling a person: Slack, a signed webhook, the log |
| [airflow.md](docs/airflow.md) | the cluster policy, `remediator spark-submit`, task-log collection, `observe` |
| [failure-types.md](docs/failure-types.md) | every error type, its evidence and its action |
| [hangs.md](docs/hangs.md) | how a job that hangs is detected, read and stopped |
| [kubernetes.md](docs/kubernetes.md) | Kubernetes access and cleanup |
| [limitations.md](docs/limitations.md) | what it does not do and what was never verified |
| [testing.md](docs/testing.md) | tests, fixtures and CI |
| [reproduction-jobs.md](docs/reproduction-jobs.md) | the jobs in `faults/` and what they did on the cluster |
| [advanced.md](docs/advanced.md) | judges, the knowledge graph, the exception catalog, new errors, public evaluation |
| [roadmap.md](docs/roadmap.md) | what is done and what is next |

[CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md)

## License

[Apache License 2.0](LICENSE)
