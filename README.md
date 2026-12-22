# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

**Handles batch failures for data engineers who cannot respond themselves.**

When a scheduled job fails, job-remediator reads the log, finds the cause and
acts on it. It waits out an outage, re-runs only what failed, restarts the
downstream tasks that were stopped, and says in the morning what failed, what
recovered and what needs a person. It runs inside Airflow and keeps its
decisions in a Postgres ledger.

### What Airflow's retries do not do

Measured on Airflow 3.4.1 with `retries=2`, a local Postgres and dbt 1.12.8.

- **A database is down for 40 minutes** (`extract >> load >> report`).
  *Airflow alone:* `extract` failed after about 1 minute, and `load` and
  `report` were marked `upstream_failed`. *With the tool:* `extract` was kept
  waiting and succeeded after about 48 minutes, then `load` and `report` ran.
  Each wrote its 100 rows once. [Late recovery](docs/late-recovery.md)
- **3 of 50 dbt models fail.** *Airflow alone:* the retry builds all 50 again.
  *With the tool:* `remediator dbt build` retries only the 3 that failed and
  the 4 they stopped, and the final tables equal a clean build. [dbt](docs/dbt.md)
- **The morning after.** *Airflow alone:* you look through the runs to find
  what failed. *With the tool:* one message, `4 failed, 2 recovered, 2 need you`,
  with a line for each task: the cause, what the tool did and a link. Its counts
  matched Airflow's metadata database. [Daily summary](docs/daily-summary.md)

## Set up

```sh
git clone https://github.com/DE-Dobby/job-remediator && cd job-remediator
python3 -m venv .venv && source .venv/bin/activate
pip install ".[airflow]"    # Python 3.10 or later; Airflow constraints: docs/install.md
```

1. Tag each DAG whose tasks are safe to run again:
   `with DAG("daily_orders", tags=["remediator:rerun-safe"]):`
   ([what the tag means](docs/rerun-safety.md#marking-a-task-in-the-dag)).
2. Where Airflow runs, set these, create the ledger and restart Airflow:

   ```sh
   export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
   export REMEDIATOR_POLICY=act
   remediator db-init --create-db
   ```

3. Optional. `export REMEDIATOR_RECOVER_FOR=3h` keeps a tagged task alive
   through a longer outage. Write `remediator dbt build` where a task says
   `dbt build`. Add [one DAG file](docs/daily-summary.md) for the morning message.

Run `remediator doctor` to check the setup. A task without the tag keeps its
Airflow retries, except where the log shows that a retry cannot help or may
repeat a write ([details](docs/airflow.md#when-airflow-decides)). To look
first, run `remediator demo` (offline) or the
[Docker walkthrough](docs/quickstart.md).

## Limits

- Pre-release. The results above come from local services and the
  LocalExecutor. Production behavior is unverified.
- Late recovery needs Airflow 3.4. On 3.3 a task is not kept alive past its
  retries.
- dbt resume needs dbt Core 1.x. With dbt v2 the command runs as written.
- The Airflow policy needs a Postgres ledger. `remediator dbt` alone needs none.
- Celery and Kubernetes executors are not verified.
- Restarting downstream tasks after a person clears a failed task needs an
  Airflow API account ([all limits](docs/limitations.md)).

## Also in this repository

A Python check of one delivery before it is written ([batch](docs/batch.md)),
`remediator diagnose` for reading a log ([casebook](docs/casebook.md)), and
verification of job output before a retry ([verification](docs/verification.md)).

[Documentation](docs/README.md) · [Changelog](CHANGELOG.md) ·
[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
