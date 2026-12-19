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
| `workload.py` | one program, parameterised: `group_list` (aggregation of a few huge groups, or many groups in few partitions, or a hot key), `bcast` (a table the broadcast threshold or a hint broadcasts), `collect` (rows to the driver), `chaos` (sleeping tasks and a fault injected into one executor of its own application), `writefiles` (a multipart write to an S3-compatible store), `spill` (a shuffle of the whole row), `readfiles`, `udf_hold` | Spark Standalone |
| `s3.py` | SeaweedFS in Docker plus a TCP relay that delays each client chunk, so a small connection pool is the bottleneck | Docker |
| `disk.py` | a 400 MB disk image mounted as the lane-3 worker's local directory, so the shuffle fills it | macOS `hdiutil` |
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
* Reproduced here on purpose, the rules measured: a lost executor (`executor_lost`: an
  executor is paused with SIGSTOP for longer than `spark.network.timeout`, with
  `task.maxFailures=1`, so the heartbeat timeout fails the job), S3 throttling
  (`s3_throttle`: S3A multipart writes through a relay that delays each chunk, with a small
  connection pool and an acquisition timeout, which fails with "Timeout waiting for
  connection from pool"), a full local disk (`disk_space`: the lane-3 worker's local
  directory is a 400 MB disk image). Each reproduces the error the classifier names.
* **Not reproduced: shuffle fetch failures** (`shuffle_fetch`). A paused executor makes a
  fetch wait instead of fail (also with `shuffle.io.connectionTimeout=10s`,
  `maxRetries=1`, one stage attempt and AQE off), and a killed one ends the job with
  `ExecutorLostFailure` (exit 137) before any fetch fails. That rule is still not validated.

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

# the K cases: an S3-compatible store and the slow relay (stop it with `s3 down`)
.venv/bin/python -m config_validation.s3 up
# the G cases: lane 3's worker keeps its local directory on a 400 MB disk image
.venv/bin/python -m config_validation.disk attach
.venv/bin/python -m config_validation.cluster start 3
```

`cluster stop N` stops that lane's History Server only. A collector that cannot reach a
History Server falls back to the task log, which classifies a partition or skew failure as
a plain heap failure; runs made while a lane's History Server was down do not count.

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
| R | `collect`, 5 - 6 M rows of 256 columns, a 3 - 8 GB driver | the result is over `maxResultSize` | `maxResultSize` (driver memory alone does not help) |
| N | `collect`, a 256m - 512m driver | the driver log says `unread block data`, or the driver heap is under Spark's minimum | driver memory |
| E | `chaos`: sleeping tasks, one executor paused for 40 - 150 s | `network.timeout` 20s - 60s | `network.timeout` |
| K | `writefiles` to the slow S3 store, pool of 1 or 2, acquisition timeout 2 - 3 s | `connection.maximum` 1 - 2 | `connection.maximum` (or the acquisition timeout) |
| G | `spill`, 1.8 - 2.8 M rows into a 400 MB local disk | lz4 | the `zstd` codec; more partitions do not help |
| L | `cv_udf_hold` with `task.maxFailures=100` and a high executor failure limit | the executor is OOMKilled and replaced until the deadline | `memoryOverhead` |

Held out (`split` in `cases.py`): the largest level of H, P, B, D, U and W; S3 - S6, C1 - C6,
N6, N7, E3, E4, K3, K4, G3, G4 and L3, L4. Of these, H4, P3, B3, D3, C1 - C3, S3, U3 and W3
were seen by the first round of work (W3 is dev since); the rest were made afterwards and
not run before the final run. The oracle summary lines of the new held-out cases were read
to check they could be fixed at all (G4 sits on the edge of the 400 MB disk: the oracle arm
failed once in the final run). Rule changes were made from dev cases only: R1 - R3, N3 - N5,
S1, S2, S7, S8, H5 - H7, E1, E2, K1, K2, G1, G2, L1, L2.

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
others rule changes; the ones after the first four are in
`24-ops-migrate-result-size-hot-key.sql` and the seed.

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
5. **`driver`, `spark.driver.maxResultSize` exceeded: raise that limit first** (doubling,
   never `0`, at most 8 times the original and 16g), and go on to `driver.memory` only when
   it has no step left. On R1 - R3 driver memory alone failed three times and
   `maxResultSize` fixed R1 and R2 in two attempts, R3 (which needs both) in three.
   Held out: C4 and C5 in two attempts and C6 (both settings) in three; the oracle needs
   the same.
6. **`skew_partition`, a hot key (`skew_hot_key`): the executor heap first.** More
   partitions cannot split a key. No workload here reaches this mode: a hot key whose rows
   are wide is classified `heap` (the S cases), and the executor heap is what fixes those
   with or without this rule. The rule is covered by unit tests and by no run.
7. **The memory step of the executor and driver heaps is 2, not 1.5.** The cap is 4 times
   the job's own value, so two steps of 2 reach it in the three attempts there are (1.5
   needs four). Dev cases H6 and H7 (made for this after the held-out H4 showed the limit):
   with 1.5 they failed 6 of 6 runs, with 2 H6 passed 3 of 3 and H7 1 of 3 (it passes only
   when 200 partitions and 1g happen to be enough). On H2, H3, H5, S7 and S8 both steps
   gave the same number of attempts, with 2 using more memory on S7 and S8 (2g and 3g
   against 1536m and 2304m). Held out, the step took H4 from fail to pass and N6 from fail
   to pass, and S3 and S6 from three attempts to two.
8. **A timeout with executors OOMKilled again and again (three or more pods, exit 137,
   the job still running) is a memory failure, not `timeout_unknown`.** The type is
   `python_mem` with a Python operator in the plan and `jvm_overhead` without, mode
   `container_sigkill`, so the overhead lever applies. Covered by unit tests; a live probe
   on the L1 case showed the evidence it reads (34 killed pods and a stage with 33 failed
   task attempts) and that the loop still read it as `timeout_unknown/still_progressing`
   before the change. Run end to end afterwards: L1 passed in two attempts at 768m, L2 in
   three, held-out L3 and L4 in three (see below).

Tried and not adopted:

* **`unread block data` with a driver heap above 512m as a heap failure.** Under 512m the
  classifier now says `driver/result_unread_block` and the driver heap is raised once; above
  it the message stays `unknown` and the loop escalates. Every small-driver case (N1 - N7,
  C1 - C3) was fixed by driver memory and by nothing else, so under 512m the lever is
  supported. Above 512m the held-out B3 shows the same message with a heap that is not the
  cause (its only fixer is the broadcast threshold), so it is not widened. The cases that
  fail here (C2 needs 4g from 512m, N7 3g, C3 nothing within 8g) fail on the 4x cap and the
  three attempts, not on the classification.
* **A hung Python UDF (W3) as `python_mem` with a smaller Arrow batch.** W3 hung with the
  driver's Python process spinning in py4j class loading before any task ran: no executor
  task, no stage and no memory evidence. That is the driver's, and there is no evidence
  for a Python memory limit, so it stays `timeout_unknown/driver_idle`. The only hang with
  evidence is the kill loop of rule 8.
* **A codec or partition lever for `disk_space`.** More shuffle partitions did not
  help G1 - G4 (the shuffle's bytes are the same); only `spark.io.compression.codec=zstd`
  did. The rules engine moves numeric settings, so there is no codec rule and the
  `disk_space` partition rule stays unproven (see below).
* `s3_throttle`: the rule sets `connection.maximum` to 500, 1000, 2000. It fixes K1 - K4
  at 500, where 8 is enough.

`make reclassify` now replays each decision with the overrides its run already had at
the time (`ledger.read_overrides(..., before_failure_id=)`); before, a fallback decision
showed as a difference (`tests/test_flow_db.py::test_reclassify_replays_...`).

## Known limits

* The oracle is single-knob (plus a pair grid for collect cases); a fix that needs
  two settings counts as no right knob. H4, H6 and H7 pass at an executor heap under the
  single-knob minimum when 200 partitions go with it, so "right knob" reads 0 for them.
  The oracle's smallest value can sit on a borderline: the G4 oracle arm failed in the final
  run, and one oracle-arm run elsewhere failed once and passed on a rerun.
* Success and the settings chosen are repeatable (three runs of each Standalone case gave
  the same settings and attempts, except B3: one pass and two escalations, the first
  classified `unknown`); wall times on a laptop are noise. E, K and G take minutes a run,
  so they were run once.
* **Not validated:** `shuffle_fetch` (not reproduced), the `disk_space` partition rule (it
  did not fix G1 - G4; the lever that did is not one the engine can move), the `s3_throttle`
  step sizes (the first step fixes the case, so 1000 and 2000 are untested), the
  timeout rule 8 beyond the L cases (a hang that is not a memory kill stays unexplained), and `skew_hot_key` (no workload reaches it).
* k3d final run (U3, L3, L4, W4, W5; the shared Docker VM had to be cleaned of unused images
  and volumes first, and the Spark image rebuilt): U3, L3 and L4 pass in three attempts
  (`memoryOverhead` 768m, then 1536m; the oracle needs 1g, so the overshoot is 1.5). The kill
  loop rule (rule 8) classified L1, L3 and L4 as `jvm_overhead/container_sigkill` while the
  job was still running; before it they were `timeout_unknown`. W4 and W5 fail for ours:
  both hang as `timeout_unknown/driver_idle` and escalate after one attempt (the batch cap
  of 64m fixes both; the "set the largest config" baseline passes them, plain retry and
  doubling do not). There is no evidence in a hung W job that a smaller batch is the
  cause, so no rule was made for it.
* Disk 400 MB, S3 relay latency 1 s and a one-second heartbeat are choices that make the
  fault happen on a Mac in minutes; they are not a model of production.

## Expert answers

`expert_answers.py` reads the accepted answers of the Stack Overflow items already in the
public corpus ([evaluation](evaluation.md)): a setting named in the answer and the
direction around it (increase / reduce words, a value, `-1`), against the setting and
direction our first applicable rule moves for the error type the question states. The
labels are machine-made; `spot_labels.csv` holds a hand check of every item the filter
kept, and the summary reports how often the machine label was right. Disagreements are
hypotheses for the experiments above, not rule changes.
