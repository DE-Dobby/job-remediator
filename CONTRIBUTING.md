# Contributing

Read the [guides](docs/README.md) to find the relevant API. For a large change,
open a short issue first so contributors can agree on the scope.

## Setup

```bash
python3 -m venv .venv          # Python 3.10 or newer
.venv/bin/python -m pip install -e '.[test]'
.venv/bin/python -m pytest
```

Tests that need a database are skipped unless `REMEDIATOR_TEST_DSN` is set. Use a
throwaway Postgres, never one that holds real data:

```bash
docker run -d --rm --name remediator-test-pg -e POSTGRES_PASSWORD=pg \
  -p 127.0.0.1:55432:5432 postgres:17-alpine
export REMEDIATOR_TEST_DSN="host=127.0.0.1 port=55432 user=postgres password=pg dbname=postgres"
.venv/bin/pytest
docker stop remediator-test-pg
```

Database tests use disposable schemas. See the [test guide](docs/testing.md)
for optional suites and [installation](docs/install.md) for Airflow dependencies.

## Rules the code keeps

- **A re-run must never become less safe.** A change that loosens a check in
  `docs/rerun-guarantee.md` or `docs/safety-limits.md` needs a test showing why, and a
  note in the pull request.
- **When unsure, escalate.** An unknown error, a missing declaration or a ledger error
  stops the automatic action and tells a person.
- **Migrations are additive and safe to run again.** A file in `infra/sql` never drops
  data, and `remediator db-init` re-runs all of them. Number a new one above the highest
  existing number; see `docs/upgrade.md`.
- **Claims need evidence.** Say what is measured, on which data, and what is not.
- No secrets, internal host names or company names in code, tests, docs or examples.

## Pull requests

- One topic per pull request, with tests. The whole suite must pass, with and without
  `REMEDIATOR_TEST_DSN`.
- Describe the change under “Unreleased” in [the changelog](CHANGELOG.md).
- Update the relevant guide and link new guides from the [documentation index](docs/README.md).
- Everything in the repository is written in English.
