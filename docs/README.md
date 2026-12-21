# job-remediator guides

[Project overview](../README.md) · [Installation](install.md) ·
[Upgrading](upgrade.md) · [Limitations](limitations.md)

## Check or repair a batch

Start with the record you can rely on. A delivery check can identify a row
lost in transit. Finding an order that never reached the source database
requires an independent record of what was sent.

| Task | Guide |
|---|---|
| Check one immutable delivery before writing | [Python Batch API](batch.md) and [separate storage](batch.md#separate-storage) |
| Stage independent records in bounded chunks before publication | [Partitioned recovery](partitioned.md) |
| Retry once with more memory after an out-of-memory failure | [Memory retry](oom-retry.md) |
| Set up output verification once per task | [Quick start](verification.md#quick-start) |
| Check a source snapshot or detect loss before intake | [Producer records](source-completeness.md) and [independent sender evidence](intake-witness.md) |
| Resume collection or inspect a published partition | [Incremental collection](incremental.md) and [partition verification](integrity.md) |
| Compare a successful load against expected data | [Data audit](data_audit.md) and [failure tracing](failure_trace.md) |
| Simulate interruptions and check the final output | [Recovery tests and pytest](recovery-testing.md) |

## Recover scheduled work

| Task | Guide |
|---|---|
| Find missing partitions and decide what to replay | [Calendar-based recovery](recovery-flow.md), [file gaps](gap-recovery.md) and [repair plans](reprocessing-plan.md) |
| Wait for upstream data or resume after a late delivery | [Dependencies](dependency-recovery.md) and [recovery history](history-recovery.md) |
| Request missing rows from an authorized archive | [Scheduled recollection](recollection.md) |
| Recompute past dates and publish corrections | [Daily close](daily-close.md), [SQLite catch-up](catchup.md) and [daily recovery](daily.md) |
| Resume publication after a destination failed | [Multiple destinations](multi-sink.md) |

## Diagnose failures and control retries

- **Investigate a failure.** Find the [failure type](failure-types.md),
  inspect [hung jobs](hangs.md) or compare [reviewed cases](casebook.md).
- **Connect a scheduler.** Try the [Airflow demo](quickstart.md) or the
  [Spark Standalone stack](small-team-setup.md). Configure [Airflow](airflow.md)
  and, for Spark on Kubernetes, [cluster access](kubernetes.md).
- **Retry only what failed in dbt.** Write [`remediator dbt`](dbt.md) where the
  task says `dbt`.
- **Decide whether to retry.** Follow the [decision process](how-it-works.md),
  [write checks](rerun-safety.md), [attempt claims](rerun-guarantee.md)
  and [verified Spark loads](verification.md).
- **Outlast an outage.** Keep a safe task waiting with
  [late recovery](late-recovery.md) and read the [morning summary](daily-summary.md).
- **Operate the service.** Inspect [reports and health checks](report.md),
  set [budgets and pauses](safety-limits.md), configure [notifications](notify.md)
  and [review a retry](review.md).

## Optional models and failure history

Start with the [advanced features](advanced.md). Read about [failure lineage](ontology.md),
[advice on escalation](advice.md), [judge policies](judges.md),
[Jev scoring](jev.md) and the [local classifier](classifier.md).

## Development and evaluation

- [Run the tests](testing.md) and [contribute changes](../CONTRIBUTING.md).
- Inspect [reproduction jobs](reproduction-jobs.md), [Spark configuration validation](config-validation.md)
  and [offline evaluation on public data](evaluation.md).
- See the [roadmap](roadmap.md), [changelog](../CHANGELOG.md) and [security policy](../SECURITY.md).
