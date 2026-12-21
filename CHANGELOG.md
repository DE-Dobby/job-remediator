# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Nothing has been released yet.

## Unreleased

### Added

- [`verify:` declarations](docs/verification.md#quick-start): declare a task's output
  verification once, with a table name such as `lake.sales.orders_{ds_nodash}`; each run
  resolves its own table and expected rows. `remediator doctor --task DAG.TASK` says what
  is missing, and a held submission now states its reason. Run `remediator db-init`
  (migration 32). The `iceberg` extra now installs PyArrow.
- Fixed: `remediator spark-submit` run by a BashOperator stopped with
  `REMEDIATOR_AIRFLOW_LOG_DIR is not set`, because Airflow cannot be imported there. The
  log directory is now read from Airflow's settings file.
- [Input row counts](docs/classifier.md#measuring-the-input) can refine retry
  scores when the effect of batch size holds up on later, verified examples.
- [Bounded recovery](docs/partitioned.md) stages separately authorized
  transformations of independent records and checks every chunk before release.
  `recover_stream` keeps one chunk in memory, and calculations that combine rows
  (joins, aggregations, windows, filters) are refused with a clear message.
- The Airflow integration [finds the input row count itself](docs/airflow.md#input-row-counts)
  from a callback, task metadata or the task log. Without a count nothing changes.
- With `REMEDIATOR_OOM_RETRY_MAX` set, a verified run that ran out of memory gets
  [one bigger retry](docs/oom-retry.md) within that maximum, then a person.
  Run `remediator db-init` (migration 31).
- A batch size between or beyond the verified ranges is held instead of scored from
  a mixed rate, and the hold names the chunk size a partitioned recovery would use.

- Fixed: under the cluster policy, a run held by output verification or by a used
  memory retry now fails instead of spending the task's remaining retries when no rule
  knows the failure.
- Fixed: runs with output verification (declared `rerun_safe: "no"`) now count toward
  verified size ranges, so the memory retry can scale with input rows. Retrain after
  upgrading; earlier judgments carry no mark and do not count.
- [Verify repairs](docs/classifier.md#record-a-repair) against the next retry
  of the failed run. The local classifier uses verified outcomes and matched
  human actions. Upgrade the ledger and retrain older models in shadow.
- [Automatic policy checks](docs/judges.md#the-promotion-check) require
  reviewed successes and an improvement over the rule. Approval applies to
  the evaluated environment, versions and thresholds.

- [Python batch checks](docs/batch.md) can stop a partial delivery before
  the application writes it or recover missing rows from a retained snapshot.
  The sender and receiver can use separate storage.
- [Daily recovery](docs/daily-close.md) reconciles late and corrected data.
  [Independent sender records](docs/intake-witness.md) help detect earlier
  losses. [Per-destination verification](docs/multi-sink.md) supports restarts.
- [Recovery tests](docs/recovery-testing.md) exercise a batch under interruption.
  [Calendar checks](docs/recovery-flow.md) identify missing partitions.
- `remediator diagnose` reads local logs and compares runs. See the
  [example logs](examples/diagnose/) and [reviewed cases](docs/casebook.md).
- [Review actions](docs/review.md) and [verified loads](docs/verification.md)
  use ledger migrations 26 through 28. See [upgrade steps](docs/upgrade.md)
  before restarting workers.
- A common small-team setup (Airflow 3.4 with the `LocalExecutor`, Spark Standalone in
  client mode, Iceberg through a REST catalog on S3-compatible storage): `docs/small-team-setup.md`
  and `examples/quickstart-standalone`, which runs it, small, with Docker.
- `spark-submit` read from where it was written down: the logged command, `spark-defaults.conf`,
  the Standalone master's `/json/`, the event log and the History Server; `remediator spark-args`
  gives an override to a plain `spark-submit` command; an executor larger than any worker is
  `hang_no_executors` (`standalone_too_large`) and escalates.
- Seven error types and eight rules for plain tasks (HTTP 429 and 5xx, other 4xx, database
  unavailable and conflicts, hung and slow timeouts); the readings of SSH, database, S3 and
  REST-catalog failures, with 73 sample logs in the tests. 55 error types and 67 rules in all.
- `execution_timeout` is told apart: `timeout_hung` (it had stopped printing) from
  `timeout_slow` (still working), for plain tasks and for Spark.
- Tasks with `retries=0`: a person is told what would have been done; with the DAG tag
  `remediator:retry` or `REMEDIATOR_MANAGED_RETRY` the side judge clears the task itself.

- A kill switch: `remediator pause`, `resume` and `paused` at global, DAG or error-type
  scope. It is stored in the ledger and checked on every decision, so it takes effect
  without restarting Airflow. While paused, a decision that would re-run or adjust
  escalates instead and notifies a person.
- Global budgets: automatic re-runs per hour and per day (global and per DAG), total
  memory increase per hour, and an automatic trip when many distinct jobs fail in a short
  window. Exceeding one escalates and sends one notification per window. See
  `docs/safety-limits.md`.
- A re-run happens at most once per failed attempt: a claim in the ledger
  (`rerun_claim`) and a check of the task's try number before clearing. See
  `docs/rerun-guarantee.md`.
- `examples/quickstart`: a Docker Compose stack (Postgres, Airflow 3, migrations applied,
  one DAG that fails safely, one that must not be re-run) and `docs/quickstart.md`.
- `remediator doctor` (database, migrations, History Server, Airflow API, policy scope)
  and `remediator report --days N` (decisions, blocks and reasons, re-run results,
  jobs without declared outputs, active overrides and pauses). See `docs/report.md`.
- `schema_migration` table: `remediator db-init` records which migration files were
  applied.
- `docs/upgrade.md`, `CONTRIBUTING.md`, `SECURITY.md`, issue and pull request templates.

### Changed

- The [documentation index](docs/README.md) groups guides by task.
- Resource and infrastructure incidents share the same membership updates.
  Tests now share PostgreSQL fixtures and a local Airflow API simulator.
- Removed unused helpers `governor.paused_reason` and
  `jobtypes.spark.collector.log_signals`. The dispatch path uses
  `governor.check`. For driver logs, use `parse_log(driver_log(...))`.
- Migration `19-ops-migrate-notify-promotion.sql` is now `20-ops-migrate-notify-promotion.sql`
  so number 19 stays free for another branch. It is idempotent; a database that already ran
  the old file needs nothing but `remediator db-init`.
- New migrations: 21 (pause and budgets), 22 (re-run claims), 23 (schema versions).
