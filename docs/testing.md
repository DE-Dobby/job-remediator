# Tests

```sh
make test
```

The default suite uses local fixtures, temporary files and loopback services.
It runs without a cluster or a PostgreSQL server. Tests classify stored evidence
(JSON fixtures in the collector's output shape), check the rule and stop logic, and play
whole runs through the core on an in-memory ledger: identity, repeated judgments,
outcomes, grouping, and shadow scoring with a fake Jev, including that no raw text
leaves.

## Fixtures

| Fixtures | Where they come from |
|---|---|
| seven | cluster captures, one per reproduction job that fails by itself |
| fourteen, for the types detected by name | the collector's output over hand-written pod objects and driver-log text in the cited source's message format |
| one, the commit-conflict writer | its log is the real driver log of the Docker run, the rest is hand-built |
| four, jobs that hung (`hang_*.json`, `timeout_*.json`) | the collector's output over a hand-written SparkApplication, pods, driver log and REST answers (`tests/test_hang.py`) |
| what a failed attempt wrote (`tests/test_write_evidence.py`) | hand-written History Server answers in the shape Spark 4.1.4 gave on the cluster |
| twenty-one Airflow task logs (`tests/fixtures/task_logs/`) | hand-written, with made-up tables, hosts and paths |

Of the task logs, five are for Spark inside a task (two follow failures read in
production logs, two are written from a job's exit codes, one did not fail) and sixteen
are for plain tasks (`plain/`): eight in the wording Python, requests and the Airflow task
SDK print, seven for the [types told apart by wording](failure-types.md#plain-tasks-told-apart-by-wording)
(written from the cited sources, never seen in a real log), and one of what the
`remediator spark-submit` wrapper writes. `tests/test_spark_submit.py` runs the wrapper
against a fake `spark-submit` program (`tests/fakespark.py`).

## The small-team setup

`tests/small_team/samples.py` holds 73 task logs written from the messages SSH, HTTP, database,
S3-compatible and REST-catalog clients print, each with the type and mode it must be read as;
`tests/small_team/spark_logs.py` builds a BashOperator `spark-submit` log.
`tests/test_small_team_failures.py` classifies them, `tests/test_spark_conf.py` reads settings
from a command, defaults, a fake Standalone master and an event log. Nothing needs Spark or
Docker. `examples/quickstart-standalone` is the end-to-end check, run by hand.

## With PyIceberg

`tests/test_iceberg_check.py` tests the Iceberg commit check on hand-written snapshots
and a fake catalog. One test needs `pyiceberg[sql-sqlite,pyarrow]` and is skipped
without it: it writes snapshots to a PyIceberg SQL catalog (SQLite, in a temporary
directory) and reads them back through the check's own process. `requirements-test.txt`
lists it, so `make test` and both CI jobs run that test; no network is used.

## Notifications and promotion

`tests/test_notify.py` sends to a fake HTTP server on 127.0.0.1 (the `hook` fixture in
`conftest.py`; it lifts the guard that stops other tests from using the network) and covers
both channels, the signature, redaction, a channel that fails, dedupe and the hourly limit.
`tests/test_promotion.py` plays the gate on the in-memory ledger, including a property test
that no score makes a decision less careful than the rules' own. Nothing here reaches a real
Slack workspace.

## With a database

Use a [disposable PostgreSQL instance](../CONTRIBUTING.md#setup).
The shared fixtures in `tests/conftest.py` create a schema for each test.
`base` loads the initial schema, `conn` adds migrations and seed data,
and `db` also directs application connections to that schema.

The SQL itself (migrations, the decision transaction, the grouping query) is tested only
when `REMEDIATOR_TEST_DSN` points at a Postgres (see `tests/test_ledger_db.py` and
`tests/test_flow_db.py`). `tests/test_promotion_db.py` covers the policy store, the replay
check, rollback and the notification table there. `tests/test_dbinit.py` runs `remediator db-init` there too: on
an empty schema, twice, over an older ledger, and with a migration that fails.

## Additional coverage

- For the delivery APIs, run `python -m pytest tests/test_batch_adoption.py tests/test_batch_exchange.py`.
  The [recovery testing guide](recovery-testing.md) explains how to exercise a custom batch.
- With the database and Iceberg dependencies installed, set `JR_LONG_TESTS=1`
  to exercise real retry windows in `tests/test_verification.py::test_live_window`.
  The local append tests require `JR_LOCAL_SPARK=1`, PySpark 4.1 and a compatible JVM.
- The [documentation index](README.md) lists every guide. Run
  `python -m pytest tests/test_doc_links.py` to check files and heading links.

## CI

`.github/workflows/test.yml` runs `make test` on every push and pull request to `main`:
once per supported Airflow version (3.3.2 and 3.4.1, each under its own constraints file, so
the adapter tests run), and once against a Postgres 17 with `REMEDIATOR_TEST_DSN` set. It
uses no secrets and never calls Jev; the tests about the private evaluation set are
skipped.
