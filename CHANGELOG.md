# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Nothing has been released yet.

## Unreleased

### Added: a daily summary

One message a day over the notification channels: what failed, what recovered, what needs
you. Add a one-line DAG file. Run `remediator db-init` (migration 35). See
[daily summary](docs/daily-summary.md).

### Added: late recovery

`REMEDIATOR_RECOVER_FOR=3h` keeps a task marked safe to re-run alive past its retries while
the cause is transient (Airflow 3.4), and starts again the downstream tasks an earlier
failure left `upstream_failed`. Off by default. Run `remediator db-init` (migration 34).
See [late recovery](docs/late-recovery.md).

### Added: `remediator dbt`, a retried dbt task runs only what failed

With dbt Core 1.x (with dbt v2 the command runs as written), write `remediator dbt build …` where an Airflow task runs `dbt build` (also `run`,
`test`, `seed`, `snapshot`). The retry runs `dbt retry` on the previous attempt's
`run_results.json`; the task succeeds only when every node of the selection has succeeded.
Where the Airflow policy acts, errors in the SQL or data stop the retries. The plugin now
exports `AIRFLOW_CTX_MAP_INDEX` to task commands. See [dbt](docs/dbt.md).

This also fixes mapped `remediator spark-submit` tasks: the wrapper recorded them as
unmapped (-1) while the policy used the map index, so a changed setting never reached the
retry.

### Changed: turning the remediator on no longer makes a task worse off

Run `remediator db-init` (migration 33). Set `REMEDIATOR_STRICT=on` where Airflow runs to
keep the earlier behaviour. See [when Airflow decides](docs/airflow.md#when-airflow-decides).

What behaves differently for an existing `act` setup:

- A task that is not declared safe to re-run keeps its own Airflow retries. It used to
  fail after the first attempt whenever a rule wanted a re-run.
- A failure that cannot be judged (ledger down, log missing, no run id, an error in the
  policy or in `Remediate`) keeps the task's own retries, with one warning in the task
  log. It used to fail the task.
- A retry whose final check cannot be made runs, without the changed setting. A retry of a
  verified output is still stopped.
- A rule's attempt cap, a budget and the mass-failure trip stop only what the remediator
  would add. They no longer end a task's remaining Airflow retries. A manual pause still
  does, for a failure the rules would re-run.
- A retry of a task that is not marked safe waits the task's own `retry_delay`, not the
  rule's delay. A task marked safe waits the longer of the two (backoff included), so it
  can take longer than under plain Airflow.
- A plain Spark task whose setting cannot be applied uses its remaining retries unchanged.
- While Airflow still has retries, a failure left to it sends no notification. The last
  attempt does.
- `remediator spark-submit` submits the job as given when the ledger does not answer,
  unless the job's outputs are verified or appended to according to `job_outputs.yaml`.
- Connection loss and unknown commit state stop a task that is not marked safe, if a write
  may have started. A marked task is retried. Failures that cannot succeed on a re-run
  (permission, credentials, wrong data, missing module, HTTP 4xx, failed validation) still
  stop every task.
- `remediator doctor` now fails when `REMEDIATOR_POLICY` is `off`, no DAG is covered, the
  installed Airflow has no retry policy, a manual pause is active or queued failures are
  not being judged. A missing API URL fails it only where something needs the API.
  `doctor` also fails when the set log directory has no task logs although Airflow's does.
- A failure that is not in the task log is now reported with a warning (the task's retries
  applied before too, silently).
- `remediator judge --workflow` uses `REMEDIATOR_SCHEDULER` unless `--scheduler` is given.

`async` judging is unchanged: it replaces Airflow's retries, so a task it does not re-run
is not re-run at all.

### Less to set up

- Installing the package registers the cluster policy as an Airflow plugin; no
  `airflow_local_settings.py` to copy.
- The DAG tag `remediator:rerun-safe` (or `remediator:rerun-safe:<task_id>`) marks tasks
  safe to run again. Where `job_outputs.yaml` lists the task too, the file governs.
- Judging and retrying inside the task needs no Airflow API URL or credentials.

### Fixed

- A task that printed nothing and timed out could be labelled `timeout_slow`, because
  lines Airflow wrote into its log counted as the task's output.
- `remediator judge` crashed with `UniqueViolation` on an attempt recorded under another
  scheduler or DAG name.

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
