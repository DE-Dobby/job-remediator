# Installing the package

The repository is also a Python package: distribution `job-remediator`, import package
`remediator`, command `remediator`. It is not on PyPI; install it from a checkout.
Python 3.10 or later.

```sh
git clone https://github.com/DE-Dobby/job-remediator && cd job-remediator
python3 -m venv .venv
.venv/bin/pip install .
.venv/bin/remediator --help
.venv/bin/remediator demo     # three bundled sample failures, offline; a simulation
```

That installs the core, the collectors, the command and the ledger's SQL, with two
dependencies: `psycopg2-binary` and `PyYAML`. `pip install -e .` installs it in place
instead, for working on the code. The local k3d stack below does not need
either: its Makefile runs the code from the checkout.

| Extra | Adds | For |
|---|---|---|
| `airflow` | `apache-airflow`, `apache-airflow-providers-cncf-kubernetes` | `remediator.adapters`: the retry policy, `RemediatedSparkJob`, the cluster policy (registered as an Airflow plugin when installed) |
| `kubernetes` | `kubernetes` (the official Python client) | the `kubernetes` collector and `remediator cleanup` ([Kubernetes access](kubernetes.md)); the `airflow` extra brings it too |
| `model` | `scikit-learn` | training the logistic model of the small classifier, `remediator model train` ([classifier.md](classifier.md)); scoring and the counts baseline need nothing |
| `iceberg` | `pyiceberg` | the built-in commit check for Iceberg tables, `commit_check: iceberg` ([rerun-safety.md](rerun-safety.md)) |
| `test` | `pytest` | running the tests |

Jev has no extra: the client uses the standard library only.

Install the `airflow` extra with Airflow's constraints file, as Airflow asks for any
installation; without it pip may pick versions Airflow was not released with. In an
environment that already has Airflow, install without the extra.

```sh
.venv/bin/pip install ".[airflow]" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.13.txt"
```

### Supported Airflow versions

**Airflow 3.3 and 3.4** (`apache-airflow>=3.3,<3.5`). The retry policy these adapters
hook into (`RetryPolicy`, AIP-105) landed in 3.3, so nothing older works, and 3.5 has not
been looked at. What was checked:

| Version | Unit tests (CI) | Run by hand |
|---|---|---|
| 3.3.2 | yes | the local stack (the cluster policy, `RemediatedSparkJob`, the side judge) |
| 3.4.1 | yes | a local api-server, scheduler and DAG processor on a Postgres: the cluster policy judging live (`act`), the `remediator spark-submit` wrapper adjusting and re-running a task, `observe` over the REST API and from the log directory |

3.3.2 and 3.4.1 are the latest patches of their lines (2026-12-18). Nothing in the adapters
needed changing for 3.4: the policy's hooks, the JSON task log and the `/api/v2`
endpoints it reads behave as on 3.3. `RemediatedSparkJob` on 3.4.1 was run against the
unit tests only, not a cluster. Airflow 3.4 needs `asyncpg` when the metadata database
is Postgres (`pip install asyncpg`, with the constraints file).

To build a wheel and install that elsewhere: `pip install build`, `python -m build`,
then `pip install dist/job_remediator-0.1.0-py3-none-any.whl`.

## Creating a ledger

The ledger is a Postgres database. `db-init` creates its tables, runs every migration
and loads the error types and rules:

```sh
export REMEDIATOR_DB_DSN="postgresql://user:password@host:5432/ops"
remediator db-init --create-db
```

```
database created: ops on host:5432
ops on host:5432: schema created, 30 migration(s) run, 55 error types, 67 rules
```

- **Where.** `--dsn` (a libpq connection string or URL), else `REMEDIATOR_DB_DSN`, else
  the separate `REMEDIATOR_DB_HOST`, `_PORT`, `_NAME`, `_USER` and `_PASSWORD`. Every
  other command reads the same settings, so with the variable exported the ledger is
  ready to use. A DSN on the command line is visible to other users of the machine in
  the process list; prefer the variable when it holds a password.
- **`--create-db`** creates the database when the server does not have it, through the
  server's `postgres` database with the same credentials. Leave it out when the database
  exists or the role may not create one.
- **Where the tables go.** The first schema of the role's `search_path`, normally
  `public`. The role needs `CREATE` on it.
- **Running it again** is safe, and is also how a ledger is upgraded after the package
  is: the schema is created only when `error_types` is not there, the migrations add
  only what is missing, and the seed inserts only the error types and rules that are
  absent. A rule changed with an `UPDATE` keeps the change, and no stored failure or
  decision is touched.
- **One transaction.** A run that fails leaves the database as it was. Two runs at the
  same time take turns (an advisory lock).

`make ops-db` does the same for the local stack with `psql` inside the Postgres pod, so
that `make up` needs no Python environment. Both run the files of
[`infra/sql`](../infra/sql) in one order: `01-ops-schema.sql` once, every
`NN-ops-migrate-*.sql` in name order, then `02-ops-seed.sql`. A new migration is a new
file with the next number; neither has a list to update.

## The local k3d stack

Requires Docker (~8 GiB for containers), k3d 5.9+, kubectl, helm and Python 3.13.

```sh
cp .env.example .env
make up                 # k3d cluster, MinIO, Postgres, spark-operator, History Server

python3.13 -m venv .venv
.venv/bin/pip install "apache-airflow[cncf-kubernetes,postgres]==3.3.2" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.13.txt"
.venv/bin/pip install duckdb pytest
make airflow-up         # Airflow UI at http://localhost:8081
make data               # TPC-DS (SF=1) and synthetic source data
```

Trigger one of the failure-reproduction DAGs, then look at what was decided:

```sh
. infra/airflow/env.sh
.venv/bin/airflow dags trigger spark_udf_oom_killed
make failures
```

The cluster keeps its data (Postgres with the ledger, MinIO, jars) outside the checkout,
in `~/.local/share/job-remediator/k3d-data`; `REMEDIATOR_DATA_DIR` moves it, and
`make down` leaves it in place. Keep the filled-in `.env` next to it, as
`~/.local/share/job-remediator/stack.env`, and link it into each checkout
(`ln -s ~/.local/share/job-remediator/stack.env .env`): the credentials then outlive a
checkout the same way the data does.

`make help` lists every target. Full Airflow setup: [`infra/airflow/README.md`](../infra/airflow/README.md). The other
reproduction jobs, including the commit conflict and the hangs:
[reproduction-jobs.md](reproduction-jobs.md).

To use the package against your own Postgres instead, see [Creating a ledger](#creating-a-ledger).

## What an installed package does not have

- The Airflow adapters import Airflow. Without the `airflow` extra (or an Airflow already
  in the environment) the command works and `remediator.adapters` does not import.
- The `kubernetes` collector needs the `kubernetes` extra, and a kubeconfig or a pod's
  service account with the rights in [`infra/rbac`](../infra/rbac/remediator.yaml)
  ([Kubernetes access](kubernetes.md)). `kubectl` is not used.
- `commit_check: iceberg` imports PyIceberg. Without the `iceberg` extra it gives no
  answer, and a re-run it could have cleared stays refused.
- The files a checkout keeps next to the code are looked for in the working directory
  instead: `.env`, `config/job_outputs.yaml` (`REMEDIATOR_OUTPUTS_FILE`, or pass the file
  to `remediator declare-outputs`) and `private/jev_eval.json` (`REMEDIATOR_JEV_EVAL`).
- The reproduction jobs, the DAGs and the cluster manifests are not part of the package.

## Versions of the local stack

| Component | Version |
|---|---|
| Spark | 4.1.4 |
| Iceberg (commit-conflict jobs only) | 1.12.0 (`iceberg-spark-runtime-4.1_2.13`) |
| Airflow | 3.3.2 (the local stack); 3.3 and 3.4 supported ([docs/install.md](#supported-airflow-versions)) |
| apache-airflow-providers-cncf-kubernetes | 10.22.0 |
| kubeflow spark-operator | chart 2.5.2 |
| k3s / k3d | v1.34.12-k3s1 / 5.9.0 |
| PostgreSQL | 18 (cluster) / 16.15 (Airflow metadata) |
| Python | 3.13.13 |
