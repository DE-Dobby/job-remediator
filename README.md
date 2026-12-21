# job-remediator

[![test](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/DE-Dobby/job-remediator/actions/workflows/test.yml)

**Check a batch before writing it. Decide whether a failed job can run again.**

Use the Python library to catch missing rows and recover them from the sender.
Use the CLI to diagnose a failure from a log. For scheduled retries, the
Airflow integration checks what the failed attempt may already have written.

[Batch recovery](docs/batch.md) · [Airflow quickstart](docs/quickstart.md) ·
[All guides](docs/README.md) · [Limitations](docs/limitations.md)

Pre-release. Install from a checkout with Python 3.10 or later. The examples
use synthetic data and local services. Production behavior is unverified.

## Try it locally

```sh
git clone https://github.com/DE-Dobby/job-remediator
cd job-remediator
python3 -m venv .venv
source .venv/bin/activate
python -m pip install .
remediator demo
```

The demo walks through three recorded failures. It explains a configuration
change, a delayed retry and a blocked write without submitting a job.
For your own log, use `remediator diagnose /path/to/task.log` or pipe it to
`remediator diagnose -`. Diagnosis is read-only.

## Check a delivery in Python

A successful transfer can still drop rows. The sender records the complete
batch **before transport**. The receiver checks the delivery before calling
its usual writer. This example uses a temporary directory and two orders.

```python
from tempfile import TemporaryDirectory
from remediator.batch import Batch, BatchBlocked

orders = [{"id": "a", "amount": 10}, {"id": "b", "amount": 20}]

with TemporaryDirectory() as state:
    batch = Batch(state, "orders", "2026-01-02", key="id")
    batch.seal(orders)
    try:
        batch.check(orders[1:])  # Order a was lost in transit.
    except BatchBlocked:
        print("Delivery incomplete. Hold the write.")
```

To **recover missing rows**, the sender retains a copy with
`seal(orders, retain=True)`. The receiver calls
`repair(delivery, allowed=may_repair, fenced=still_owner)` under an exclusive
write lock and passes the verified rows to its writer. The application supplies
both permission checks and owns the final commit.

| What you have | Where to start |
|---|---|
| One local directory | [Check, recover and replay](examples/batch.py) with `python -m examples.batch` |
| Separate sender and receiver storage | [Connect an authenticated request handler](docs/batch.md#separate-storage). Try the loopback demo with `python -m examples.batch_exchange` |
| Corrections or gaps before the sender closed the batch | [Compare independent records](docs/intake-witness.md) and [recover by date](docs/daily-close.md) |
| A partial write to several destinations | [Verify and resume each destination](docs/multi-sink.md) |
| A large, row-independent transformation | [Stage and verify bounded chunks](docs/partitioned.md) before publishing once |
| A job you want to test under interruption | [Run recovery tests with pytest](docs/recovery-testing.md) |

`Batch` assumes an immutable snapshot per job and date that fits in memory.
It cannot detect records missing from the original snapshot. Keep recovery
state persistent and protect retained rows. See the [storage contract](docs/batch.md#input-and-storage-contract).

## Investigate a failed job

```sh
remediator diagnose examples/diagnose/ingest.log
remediator diagnose examples/diagnose/failed.log --compare examples/diagnose/previous.log
```

Compare a failure with a previous run, inspect the evidence and decide what
to check next. Use `--json` for automation. See [sample logs](examples/diagnose/)
and [reviewed cases](docs/casebook.md).

## Connect Airflow

Start with the [local Docker Compose walkthrough](docs/quickstart.md) or the
[Spark Standalone example](docs/small-team-setup.md). The Airflow integration
uses a PostgreSQL ledger. The Python delivery checks and local log diagnosis
work independently of Airflow.

1. [Install the adapter](docs/install.md) and [initialize or upgrade the ledger](docs/upgrade.md).
2. Enable [observe mode](docs/airflow.md) for selected tasks. Inspect
   `remediator doctor` and `remediator report --days 7`.
3. Mark safe tasks in their DAGs or [declare writes](config/job_outputs.yaml), including
   [external effects](docs/review.md), and review [retry limits](docs/safety-limits.md) before enabling `act`.

The policy starts disabled. In acting mode a task keeps its own Airflow
retries unless there is [evidence against running it again](docs/airflow.md#when-airflow-decides),
such as a write that may already have happened. For a task you
[mark safe to run again](docs/rerun-safety.md#marking-a-task-in-the-dag), a rule
can also delay a retry, retry unchanged or adjust a Spark setting.
[Attempt claims](docs/rerun-guarantee.md) limit duplicate dispatch.
`remediator pause` stops retries.

For comparable batches, an [optional input count](docs/classifier.md#measuring-the-input)
lets the local classifier check how similar retry sizes fared across jobs.

[Documentation](docs/README.md) · [Changelog](CHANGELOG.md) ·
[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
