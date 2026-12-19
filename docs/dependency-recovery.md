# Waiting for daily inputs

Use this opt-in path for **small, single-host batch transforms** that consume immutable
files and publish one versioned partition. A failed Airflow task and its recovery must
run the same reviewed Python transform. The transform takes a dictionary of input bytes
and returns nonempty bytes. It must validate its schema and business dates, finish
synchronously and have no other effects. There is no sandbox for application code.

For example, a daily net amount needs both orders and refunds. An independent check can
finish while refunds are missing. The next sensor poke reads both commits again. After
the net file is written and verified, a dependent load can consume it in the same poke.

## Deployment

1. Use one trusted POSIX host, a persistent local directory and one SQLite journal per
   ops ledger. Keep journal, lock files and immutable generations together across
   restarts. Exclude other writers, symlinks, mutable aliases and untrusted producers.
   Use a distinct absolute path for every job, partition and generation. Reserve its
   adjacent `.commit` for the same writer. Only readers that check commits may consume
   these files. Avoid network filesystems and distributed worker pools.
2. [Declare outputs](rerun-safety.md) before judgment. Each opted-in task must have
   exactly one `path` matching its generation, `write_mode: overwrite_partition`,
   `rerun_safe: "yes"` and job-level `external_writes: none`. The adapter uses exclusive
   creation even for a reviewed replaceable partition. Never point it at an existing
   partition. Pin the declaration through recovery. A changed revision blocks dispatch.
3. Use this path as the sole retry owner for those tasks. Disable native retries,
   automatic clearing and competing side-judge queues for them. After a confirmed
   failure, obtain the exact failed `core.RunIdentity` from trusted scheduler context
   with job type `airflow_task`. Run `decision = core.judge(run)` in the acting deployment
   and retain the decision ID with the job, partition, expected versions, original
   absolute deadline and reviewed transform. Keep observe-only deployments in observe
   mode. Never construct authority from plan fields or task output.
4. Only stored automatic `retry` and due `retry_after` decisions are eligible.
   For example the seeded `freshness_not_met` rule waits 900 seconds. The seeded
   `source_missing` escalation stays escalated. Handle approval-required work in
   [review](review.md). This adapter cannot consume approvals or release holds.
   Avoid manual clears while it owns a partition. A check failure requires inspection.
5. Schedule the sensor on that host. Give its timeout room for every registered
   deadline plus at least one extra poke. Keep running until there are no waiting
   entries, even when other entries are held. The sensor reports recovery separately.
   The original Airflow instance remains failed. Use the verified output or recovery
   sensor as the downstream dependency. There is no scheduler mutation or automatic
   change to the original attempt's outcome.

## Python interface

The following application code assumes an existing trusted registration with a failed
run and decision ID. Use absolute Unix times in seconds from the persisted batch
contract. Set `since` to the earliest acceptable production time for each generation,
including older unaffected inputs. Never reset it on a poke.

```python
from remediator.dependency_recovery import File, Retry, publish, tick

def register(root, day, run, decision_id, since, deadline, transform):
    orders, refunds, net = [(name, day) for name in ("orders", "refunds", "net")]
    files = {k: File(root / day / (k[0] + "-v2.csv"), "v2", since)
             for k in (orders, refunds, net)}
    jobs = {net: Retry(run, decision_id, (orders, refunds), deadline, transform)}
    steps = [{"job": "net", "partition": day,
              "requires": [{"job": name, "partition": part}
                           for name, part in (orders, refunds)]}]
    return root / "recovery.db", steps, jobs, files

# In each producer after validating all rows and source completeness
# publish(("orders", day), files[("orders", day)], orders_csv_bytes)
# publish(("refunds", day), files[("refunds", day)], refunds_csv_bytes)
# Use None instead of bytes only for a definitive producer failure.

# In the sensor process
# results = tick(*register(...))
```

A planner can supply the ordered `steps` list alone. Require complete, reviewed steps.
The registered jobs and direct input sets must match exactly, with every scheduled
parent before its children. Key partitions are ISO days or months. Explicitly pin
every member of a monthly window and any unaffected input in `files`. Only scheduled
steps go in `jobs`. Extra plan fields never supply code, paths, versions or permission.

The [Airflow helper](../examples/dependency_sensor.py) uses a rescheduling TaskFlow
sensor. Install the helper alongside the DAG. Inside the DAG context use
`recovered = recovery_sensor(load_trusted_registration, timeout=7200)` where the
zero-argument callable loads the four values above for the same failed batch each
time. For separate success signals split independent components into separate sensors.
Do not run a component while any of its registered prerequisites are omitted.

## Use a date plan

From a fresh checkout on a POSIX host with Python 3.12, run

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install '.[test]'
python -m remediator.reprocessing_plan examples/reprocessing/net.json orders 2023-12-31 --mode corrected
python examples/reprocessing/recover.py
python -m pytest -q tests/test_planned_recovery.py
```

The [example](../examples/reprocessing/recover.py) has two entry points.
The standalone comparison uses temporary files and SQLite and simulates
authorization in its own process. It compares 182 output records per case,
including refunds statistics and January totals. A December 31 correction
selects net, December and seven windows ending through January 6. Opposite
changes on December 15 and 16 select eleven partitions, four with changed
values. The planner only knows dependencies.

For a deployed, reviewed retry use the example's `registration` function
with the [net declaration](../examples/reprocessing/net.json) beside it.
Follow the deployment steps above first. Keep this directory and generation
exclusive to the batch. The producer publishes each committed input once.

```python
from examples.reprocessing.recover import registration
from remediator.dependency_recovery import publish, tick

args = registration(root, day, since, deadline, run, decision_id, transform)
files = args[-1]
# In the respective producers
publish(("orders", day), files["orders", day], orders_bytes)
publish(("refunds", day), files["refunds", day], refunds_bytes)
# In the recovery worker, or return args from the sensor callback
results = tick(*args)
```

Here `root` is an existing resolved directory, and the caller supplies the
failed attempt, decision and reviewed date-validating transform. Both inputs
are pinned to v2. Only orders caused the change. The planner's `requires`
includes refunds too. Register `Retry(..., action="recompute", causes=(orders,))`
independently of the plan. Pin causes in planner order. A source step under
`recollect` requires a separately authorized source retry with empty causes
and inputs. An action describes the operation only. A new backfill or first
attempt belongs to the normal scheduler. Never invent failed attempts.
Use the entire planned batch only when each step has its own eligible retry.
An unknown plan, missing registration or mismatched contract requires review
before running. Invalid registrations raise before any dispatch. File retries
reject configured commit hooks. No command is needed to check these outputs.

## Failure boundaries

* The producer writes and syncs the data, then a JSON list containing job, partition,
  version, commit time and SHA-256 digest (null for failure). A digest checks integrity.
  The trusted producer is responsible for truth and completeness of the commit.
  Generation IDs must never be reused. Old, malformed, future or mismatched evidence
  cannot release work. A matching failure immediately holds dependents.
* Each poke acquires a nonblocking per-decision lock and retains the earliest deadline.
  It verifies commits, then uses the existing side-judge claim and dispatch guard
  including current scheduler identity, attempt, write evidence, governor and limits.
  It rereads inputs after claiming, passes only captured direct bytes to the transform
  and verifies the committed output. The journal also binds completed data to its
  transitive input digests. Keep transforms short since the dispatch lock spans the
  synchronous publication. Enforce a worker execution timeout for stuck code.
* A prior output, interrupted claim or uncertain publication is terminal. Inspect
  claim, files and journal before arranging a new reviewed generation. There is no
  automatic replay. A terminal hold invokes the existing notifier once per decision
  with the affected partition and reason. Inspect the journal if delivery fails.
  A crash between recording a hold and sending may lose that notice. The journal
  survives process restarts, with no guarantee across disk loss or power failure.

## Reproduce locally

Run `python -m examples.dependency_recovery` and
`python -m pytest -q tests/test_dependency_recovery.py` from the repository root.
Use the experiment in a separate process only. It substitutes the ops/scheduler
authorization boundary and alert receiver for synthetic jobs. The test suite also
exercises real dispatch, claim and governor logic with simulated backend responses.

The experiment reads real CSV files, inserts signed cents into SQLite, sums by day
and reads back the net amount (1,000 cents) and loaded CSV. After a common initial
failure the fixed policy launches each unfinished job on ticks 0 and 1, stopping on
success. Both policies check the same files. Refunds arrive on tick 0, orders on
tick 1 or 3. Tick 5 compresses the deadline. No operator supplies a second signal.

| Scenario | Fixed correct / attempts | Gated correct / attempts | Fixed / gated wasted attempts | Fixed / gated holds and alerts |
| --- | --- | --- | --- | --- |
| Early | 3 / 5 | 3 / 3 | 2 / 0 | 0 / 0 |
| Late | 1 / 5 | 3 / 3 | 4 / 0 | 2 / 0 |
| Source failed, timeout, old version or partial target (each) | 1 / 5 | 1 / 1 | 4 / 0 | 2 / 2 |

Each hold produced one simulated alert. The independent job finished on tick 0 in all
cases. Missing counts include intentionally held outputs. Duplicate publications and
invalid completions were zero. JSON lines report launches, repeated launches, wasted
attempts, verified outputs, holds, missing outputs, alerts, logical completion ticks
and measured loop milliseconds separately. Local journal overhead can exceed the cost
of an empty retry. These timings exclude scheduler latency and real waiting.
