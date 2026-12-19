# Contributing

Thanks for looking. This is a small project; a short issue before a large change saves
everyone time.

## Setup

```bash
python3.13 -m venv .venv          # 3.10 or newer works
.venv/bin/pip install -e . pytest psycopg2-binary
.venv/bin/pytest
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

Each database test creates and drops its own schema. A few tests also need Apache Airflow
installed (see `docs/install.md`); they are skipped without it.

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
- Add a line under "Unreleased" in `CHANGELOG.md`.
- Update the document that describes the behaviour you changed.
- Everything in the repository is written in English.
