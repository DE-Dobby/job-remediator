# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Nothing has been released yet.

## Unreleased

### Added

- A common small-team setup (Airflow 3.4 with the `LocalExecutor`, Spark Standalone in
  client mode, Iceberg through a REST catalog on S3-compatible storage): `docs/small-team-setup.md`
  and `examples/quickstart-standalone`, which runs it, small, with Docker.
- `spark-submit` read from where it was written down: the logged command, `spark-defaults.conf`,
  the Standalone master's `/json/`, the event log and the History Server; `remediator spark-args`
  gives an override to a plain `spark-submit` command; an executor larger than any worker is
  `hang_no_executors` (`standalone_too_large`) and escalates.
- Seven error types and eight rules for plain tasks (HTTP 429 and 5xx, other 4xx, database
  unavailable and conflicts, hung and slow timeouts); the readings of SSH, database, S3 and
  REST-catalog failures, with 73 sample logs in the tests. 55 error types and 61 rules in all.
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

- The README starts with a short summary, a demo and the safety guarantees; the judges,
  knowledge graph, classifier, exception catalog and public evaluation moved to
  `docs/advanced.md`.
- Migration `19-ops-migrate-notify-promotion.sql` is now `20-ops-migrate-notify-promotion.sql`
  so number 19 stays free for another branch. It is idempotent; a database that already ran
  the old file needs nothing but `remediator db-init`.
- New migrations: 21 (pause and budgets), 22 (re-run claims), 23 (schema versions).
