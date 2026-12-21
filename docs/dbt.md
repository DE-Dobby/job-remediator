# dbt: a retry runs only what failed

A task runs `dbt build`, 3 of 50 models fail because the database was briefly
unreachable, and Airflow's retry builds all 50 again. With one word added to the
command, the retry runs `dbt retry` instead: the failed and skipped nodes only.

```python
BashOperator(
    task_id="build",
    bash_command="cd /opt/dbt/shop && remediator dbt build --target prod",
    retries=2,
)
```

## Setup

1. Install the package where Airflow's workers run the task
   ([`install.md`](install.md)); dbt may live in its own virtualenv.
2. Write `remediator dbt` where the task says `dbt`, and restart Airflow once.

That is all for resuming: it needs no database, no setting and no tag. `dbt` is taken
from `PATH`; `REMEDIATOR_DBT_BIN=/opt/venvs/dbt/bin/dbt` names another one.

To also stop the retries that cannot help (an error in the SQL or in the data), the
task needs the [cluster policy](airflow.md#cluster-policy-no-dag-changes) in `act` mode:
the ledger (`remediator db-init`), `REMEDIATOR_DB_DSN`, `REMEDIATOR_POLICY=act` and the
tag `remediator` or `remediator:rerun-safe` on the DAG. `remediator doctor` checks it.

## dbt versions

Resume works with **dbt Core 1.x** (tested: 1.12.8 with dbt-postgres 1.11.0). With any
other dbt, **v2 included** (the `dbt` package on PyPI, `dbt-oss`), `remediator dbt` runs
the command exactly as written on every attempt, prints no verdict, and says so:

```
remediator dbt: resume needs dbt Core 1.x, and `dbt --version` says 'dbt 2.0.20' (dbt v2 is not supported yet); running the command as written
```

A new `pip install dbt` gets v2. To resume, install dbt Core in its own virtualenv
(`pip install "dbt-core<2" dbt-postgres`) and point `REMEDIATOR_DBT_BIN` at it. The
version check runs `dbt --version` once per attempt, about a second with 1.x.

## What a retry runs

With dbt Core 1.x, `build`, `run`, `test`, `seed` and `snapshot` are resumed. Every other command is
passed to dbt unchanged. The first attempt runs the command as written. A later attempt
runs `dbt retry` on the previous attempt's `run_results.json`, so the selection is dbt's.
The task succeeds only when every node of the first selection has succeeded in one of
the attempts.

The whole command runs instead, and the task log says why, when:

| The log says | Meaning |
|---|---|
| the previous attempt left no state here | another worker host, a cleaned or redeployed directory, or the command is not the same as before |
| saved state is missing or damaged / damaged or was replaced | a file does not match what was written |
| ended before dbt wrote run_results.json | dbt was killed, or failed before any node |
| files or profiles.yml changed / an environment variable changed | another project version or target |
| the previous attempt succeeded | someone cleared a successful task: a new request |
| a test failed in the previous attempt | `dbt retry` would test the same data again without building it again |
| every error ... was in the SQL or the data | someone cleared it after an SQL error. The fix may need upstream models built again |
| another run of this project ... has written to the same target | an overlapping run with other `--vars` or environment rebuilt nodes this one would have skipped |
| a hook (on-run-start/on-run-end) failed | dbt does not run it on retry as part of a node |
| `--fail-fast`, `--state`, `--defer`, `--no-write-json` | such a command is never resumed |
| map index ... | the package is not installed in the Airflow that runs the task |

State belongs to one DAG run, task, map index and command. It is kept under
`target/remediator/` in the project (`REMEDIATOR_DBT_STATE_DIR` moves it) for 7 days.
With several worker hosts a retry often lands elsewhere and runs everything, unless that
directory is on a shared volume. Each attempt builds in its own `--target-path`;
`run_results.json` and `manifest.json` are copied back to the usual one (after a resume
`run_results.json` lists only the nodes of that attempt, as after `dbt retry`).

[Late recovery](late-recovery.md) keeps a task alive under the same try number. Such a
late run resumes from the run before it, with the same exceptions as above, and works with
`retries: 0` too. If the run before it was on another worker host and the state directory
is not shared, it resumes from the newest state found here, or runs the whole command.

`REMEDIATOR_DBT_RESUME=off` makes every attempt run the whole command.

## Errors in the SQL or the data

Each failed node is read from dbt's own message. A failed data test, a syntax error, a
missing column and the like come back the same way, so when nothing else failed, the
policy fails the task without its remaining retries, marked safe or not. When some
nodes failed for a passing reason and others not, the log lists both groups; the retry
runs, and the attempt after which only SQL or data errors remain ends the task. (With a
failed data test in that mix, the retry is the whole command, as under plain Airflow.)
A message the wrapper does not recognise is not an error it stops for.

## A node that failed in the middle of writing

What matters is whether the warehouse may have committed (the connection was lost), and
whether running the node again then gives the same result:

| Materialization | dbt-postgres | Running it again after a commit |
|---|---|---|
| `view`, `table`, `materialized_view`, `seed` | built aside or in one transaction | replaces the result: same |
| `snapshot` | one transaction | compares with what is there: same |
| `incremental` with `unique_key` (`delete+insert`, `merge`) | one transaction | merges by key: same |
| `incremental` without `unique_key`, `append`, custom ones, any node with a `pre-hook` or `post-hook` | the hook or the adapter decides | may write twice |

For the last row the failure is reported as a lost connection, which stops the retries
of a task that is not tagged `remediator:rerun-safe`
([`rerun-safety.md`](rerun-safety.md)). A lock timeout, a deadlock or a refused
connection left nothing behind. The table is from how dbt and PostgreSQL work; other
warehouses have other transaction rules, and only dbt-postgres was tested.

Resuming itself needs no tag: it runs fewer nodes than the retry Airflow would have
made. A model that succeeded is not rebuilt, so it holds the data it read on that
attempt. An incremental `append` model that succeeded is also not appended a second
time, which a full retry would do.

## Cosmos and other ways to run dbt

With [Astronomer Cosmos](https://github.com/astronomer/astronomer-cosmos) in its
one-task-per-model layout, Airflow already retries just the failed model: this is not
needed. It is for the task that runs one dbt command over many nodes. It was tested
with `BashOperator`. A `KubernetesPodOperator` pod has neither Airflow's context
variables nor the previous pod's files, so it runs the whole command. `dbtRunner` in
a Python task is not covered.

## Limits

Changes made to the warehouse by anything that did not go through this state directory
(another DAG on another host, a person) are not seen: a resume builds on whatever is
there. If that is possible for your project, set `REMEDIATOR_DBT_RESUME=off`.
