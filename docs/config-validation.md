# Config-change validation

Do the `adjust` rules pick a setting that fixes the failure, and a value that is no larger
than it has to be? This is checked against ground truth made here: workloads that fail on
purpose at several sizes, a search for the smallest config that makes each of them
succeed (the *oracle*), and the remediator's real loop run from an under-provisioned start
and scored against that oracle. [`config_validation/`](../config_validation/) is the harness;
nothing it produces is in the repository. Results and the verdict are in the report of the
run that was made with it, not here.

## What runs

| Part | What | Runtime |
|---|---|---|
| `workload.py` | one program, four kinds, parameterised: `group_list` (aggregation of a few huge groups, or many groups in few partitions, or a hot key), `bcast` (a table the broadcast threshold or a hint broadcasts), `collect` (rows to the driver), `udf_hold` | Spark Standalone |
| `faults/jobs/cv_udf_hold.py` | a pandas UDF that holds memory or works on large Arrow batches | k3d + spark-operator |
| `cases.py`, `k8s.py` | the cases: a workload at a level, the start config, the knobs the oracle searches, `dev` or `heldout` | |
| `oracle.py` | each knob moved alone from the start config over its value grid; the smallest working value per knob | |
| `experiment.py` | the remediator loop and four baselines on a case, scored against the oracle | |
| `expert_answers.py` | accepted Stack Overflow answers against the setting and direction our rule would choose | |
| `report.py` | the tables | |

The loop is the real code: `remediator.spark_submit.submit` (the wrapper) runs
`spark-submit`, the collector reads the task log the wrapper writes and the History
Server, `core.judge` classifies and applies the rule, and the next attempt gets the
settings the ledger holds. The ledger is the in-memory one the tests use
(`tests.conftest.FakeLedger`), the rules are `tests/fixtures/rules.json` (a copy of the
seed) or a variant. On k3d the submit side is `faults/submit.py` (the same manifest
`RemediatedSparkJob` patches) and the collector is the Kubernetes one: pod exit codes,
`OOMKilled`, the History Server.

What the two runtimes can and cannot show:

* **Standalone on a Mac**: real executor and driver JVMs with their own `-Xmx`, so heap
  OOM, a broadcast that does not fit the driver, `maxResultSize`, too few partitions and
  a hot key all fail and are fixed as in a cluster. There is no container, so memory
  *overhead* and `pyspark.memory` do nothing here, and no exit code 52 or 137: the
  collector's log reader stands in (a `Lost task ... executor N: java.lang.OutOfMemoryError`
  line is the executor's heap).
* **k3d**: memory limits are cgroups. A Python process over its container's limit is
  `OOMKilled`, so `memoryOverhead` and `pyspark.memory` are real levers.
* Not reproduced: shuffle fetch failures, a full local disk, S3 throttling, executor loss
  by heartbeat. Those rules (`shuffle_fetch`, `disk_space`, `s3_throttle`, `executor_lost`)
  are not validated here.

`local-cluster[N,cores,MB]` is not used: it ignores `--executor-memory` (its third
argument is the executor heap).

## Setup

```sh
# Java 17 and the test venv (docs/testing.md), plus Spark itself
brew install openjdk@17
uv venv --python 3.13 .venv
uv pip install --python .venv/bin/python -r requirements-test.txt "pyspark==4.1.1" pandas pyarrow
export CV_DATA=~/projects/job-remediator-data/config-validation     # outside the checkout

# one Standalone master + worker per lane, and a History Server for each lane
.venv/bin/python -m config_validation.cluster start 0 1 2
# broadcast tables for the B and D cases (written once)
.venv/bin/python -m config_validation.prepare
```

A Mac's memory is the limit: one lane is a master, a worker, a History Server and the
application (a 1-6 GB driver and two executors); three lanes at once is about 12 GB.
k3d needs Docker (Colima) and `make up` ([install](install.md#the-local-k3d-stack));
`kubectl port-forward -n spark svc/spark-history-server 28080:18080` gives the collector
its History Server.

## Running

```sh
# ground truth: one oracle file per case in $CV_DATA/oracle/
.venv/bin/python -m config_validation.oracle --split dev            # Standalone cases
.venv/bin/python -m config_validation.k8s oracle --cases U1,U2,W1,W2

# the loop and the baselines; results in $CV_DATA/results/<name>.jsonl
.venv/bin/python -m config_validation.experiment --name dev-v0 --cases H1,H2,H3 --lane 0
.venv/bin/python -m config_validation.experiment --name dev-v1 --cases H3 --arms ours \
    --rules $CV_DATA/rules/v1.json
.venv/bin/python -m config_validation.k8s run --name k8s-dev --cases U1,U2,W1,W2

.venv/bin/python -m config_validation.report --names dev-v0 --split dev
.venv/bin/python -m config_validation.expert_answers --corpus <corpus dir> --out $CV_DATA/expert
```

`config_validation.rule_variants` builds the rule sets that were compared from the seed,
one named change each.

## Cases

| Family | Workload | Start | The setting that fixes it |
|---|---|---|---|
| H | `group_list`, 4 keys, 8 to 24 M rows | 512m executor, 8 partitions | executor memory; a partition count that stops two keys sharing a partition |
| P | `group_list`, 200 keys, 8 to 32 M rows of 256 B | 1g, 2 partitions | partitions, or more memory |
| S | `group_list`, one key holding 40-70 % of 16 M rows | 1g, 200 partitions | memory (more partitions cannot split one key) |
| B | `bcast`, a 0.6 - 1.8 M row table the job's own high threshold broadcasts | 1536m driver | a lower threshold, or driver memory |
| D | the same table broadcast by a hint | 1g - 2g driver | driver memory only |
| C | `collect`, 3 - 8 M rows | 512m driver | driver memory, and `maxResultSize` for the large ones |
| U | `cv_udf_hold`: 300-800 MB held by each Python task | 512m + 384m overhead | `memoryOverhead`, or `pyspark.memory` |
| W | `cv_udf_hold`: Arrow batches of 0.5-2 GB | same | a smaller Arrow batch cap |

Held out: S and C entirely, and the largest level of H, P, B, D, U and W (`split` in
`cases.py`). Their oracle and loop results were not looked at while the rules were
changed. The held-out oracle ran during the tuning, and its log was not read except for
which cases failed at the start. The oracle summary lines of some held-out cases (the
smallest working value) were also seen by accident, before the held-out loop ran; no rule
was changed afterwards from them. The held-out loop ran once with the final rules (and
once, ours only, with the original rules for comparison); it was not repeated.

## What the scoring means

* **success**: the run ended `COMPLETED` within the attempts (`REMEDIATOR_MAX_TRIES`, 3).
* **right knob**: every setting the loop changed is one the oracle found to fix the case
  *alone*. A case fixed only by two settings together counts as a miss, and says so.
* **overshoot**: the final value of a memory setting over the oracle's smallest working
  value on its grid (below 1 means the loop's value was between two grid points).
* **cost**: core-hours and GB-hours of what each attempt *asked for* (executors, driver,
  overhead), multiplied by its wall time, for every attempt, failed ones included.
* Baselines pay for their failed first attempt: plain retry three times, double every
  memory setting once, set the largest config the machine allows (each after one failed
  attempt), and the oracle's cheapest working config (a bound, not a policy).

Safety is not scored per run: the harness writes to a `noop` sink and sets
`REMEDIATOR_RERUN_UNKNOWN=allow`. None of the rule changes touches the re-run gate
([re-run safety](rerun-safety.md)); `tests/test_rerun_safety.py` is what guards it.

## Rule changes

Each was made from a failure of a development case. The first was a classifier gap, the
others rule changes with a migration (`19-ops-migrate-fall-through.sql`) and a seed edit.

1. **Executor OOM in a Standalone log is the executor's heap.** With no pod, an executor
   `java.lang.OutOfMemoryError` was read as the driver's (`driver.memory` raised, never
   fixing it). A `Lost task ... executor N: java.lang.OutOfMemoryError` line now counts as
   an executor JVM OOM, as exit code 52 does on Kubernetes.
2. **`skew_partition`: partitions once, then the executor heap.** More partitions cannot
   split a hot key; the same step twice failed the same way. New condition
   `not_moved:<path>` (true until an attempt of this run was re-run with that setting
   changed; a value kept from an earlier run does not count), and a second rule for the
   executor heap.
3. **`driver`, a failed broadcast build in a job that declares the broadcast threshold:
   lower the threshold first.** New `fall_through` rule flag: a rule whose lever has no
   step left lets the next rule apply instead of escalating (a job that hints its
   broadcast, or sits at `-1`, goes on to driver memory).
4. **`python_mem`, a killed container: the declared Arrow batch cap is lowered, otherwise
   `executor.memoryOverhead` is raised.** The batch lever cannot help a task that holds
   its memory.

Tried and not adopted: a memory step of 2 instead of 1.5 (same success, one fewer attempt
on one case, 1.5x overshoot on another).

## Known limits

* A driver heap of 512m or less fails with `IllegalStateException: unread block data`
  while the result is deserialised. The classifier leaves it `unknown` (the same message
  on Stack Overflow is mostly a serializer or version mismatch), so the loop escalates
  instead of raising the driver heap. Cases that start that low show this.
* The oracle is single-knob (plus one pair grid for collect cases); a fix that needs
  two settings counts as no right knob. The oracle's smallest value can sit on a
  borderline: one oracle-arm run at the smallest value failed once and passed on a rerun
  (`heldout-oracle`, which replaces it in `report.py`).
* One run per case and arm; wall times on a laptop are noisy, success and the knobs
  chosen are the signal, not the cost columns.
* `make reclassify` does not pass the settings already moved, so a fallback decision
  can show as a difference there.
* Not covered: shuffle fetch failures, disk space, S3 throttling, lost executors.

## Expert answers

`expert_answers.py` reads the accepted answers of the Stack Overflow items already in the
public corpus ([evaluation](evaluation.md)): a setting named in the answer and the
direction around it (increase / reduce words, a value, `-1`), against the setting and
direction our first applicable rule moves for the error type the question states. The
labels are machine-made; `spot_labels.csv` holds a hand check of every item the filter
kept, and the summary reports how often the machine label was right. Disagreements are
hypotheses for the experiments above, not rule changes.
