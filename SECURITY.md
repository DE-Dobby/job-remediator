# Security policy

## Reporting a vulnerability

Please do not open a public issue for a security problem. Use GitHub's private
vulnerability reporting ("Security" tab, "Report a vulnerability") on this repository.
Include what you found, how to reproduce it, and the version or commit.

There is no release yet and no service-level promise: this is a small project, and a
report will be answered as soon as a maintainer can.

## What matters most here

The tool can re-run jobs and change their settings, so these are the areas to look at:

- **Re-run safety.** Anything that makes a job re-run, or change a setting, when the safety
  checks (`docs/rerun-guarantee.md`, `docs/safety-limits.md`) say it should not.
- **Secrets in logs.** Log text is redacted before it reaches a notification, a judge or the
  ledger (`docs/advanced.md`, `remediator/redact.py`). A pattern that slips through is a bug.
- **Credentials.** The Airflow API credentials, the database DSN and the notification
  webhook are read from environment variables. Finding one in the ledger, a log line or a
  notification is a bug.
- **SQL.** Ledger queries are meant to be parameterised; an injection path would be a bug.

## Running it safely

- Start in observe mode (`REMEDIATOR_POLICY=observe`) and read `remediator report`
  before enabling `act`.
- Give the Airflow API user only the rights the tool needs (read task instances, clear a
  task instance).
- The quick start in `examples/quickstart` is a demo: it uses a throwaway password,
  accepts any login in Airflow, and binds only to 127.0.0.1. Do not expose it.
