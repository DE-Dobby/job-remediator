# How a retry decision works

This guide covers the Airflow and Spark retry path. For a scheduled Python
job that verifies rows before writing, start with the [Batch API](batch.md).

```mermaid
flowchart LR
  S["Scheduler<br/>(Airflow)"] <-->|run identity ⇄ settings, decision| AD[adapter]
  AD <--> C["core<br/>judge · overrides · stop"]
  C <--> J["job type<br/>(Spark)"]
  J -->|CR · pods · log · History Server| K["Spark job<br/>(cluster)"]
  C <--> F[("Postgres<br/>ops")]
```

## From failure to decision

1. **Collect** signals from outside the job: the `SparkApplication` CR, pod exit codes
   (137 vs 52), the driver log, and the Spark History Server.
2. **Classify** the failure into an error type ([failure types](failure-types.md)).
3. **Decide** by the rule stored in Postgres for that error type. A rule has one of four
   actions:

   | Action | What happens |
   |---|---|
   | `adjust` | one setting moves one step, then the job re-runs |
   | `retry` | the job re-runs as-is |
   | `retry_after` | the job re-runs as-is after the rule's `delay_s` seconds (plus up to its `jitter_s`, fixed per failure) |
   | `escalate` | no re-run; the failure is marked for a human |

4. **Re-run** through Airflow's `retry_policy`. The next attempt applies every setting
   changed so far, not only the last one. Under the Airflow adapter a `retry_after` delay is used only for
   a task marked safe to re-run, when it is longer than the task's own delay
   ([a marked task waits longer](airflow.md#a-marked-task-waits-longer)).
5. **Stop** (the decision becomes `escalate`) when any [stop condition](#stop-conditions)
   holds.
6. **Keep what worked.** When a run succeeds, the settings it changed are marked verified
   and later runs of that job start with them. Settings from a run that stopped are not
   carried over. A kept setting is [tried one step lower](#kept-settings) again later.

Every failure, its evidence, the rule's action and the final decision are stored, so a
change to the classifier can be replayed against past failures (`make reclassify`), and
the failures waiting for a human are one query: `WHERE decision = 'escalate'`
(`make failures` lists them with the reason, and the re-runs refused as unsafe on their
own).

## Stop conditions

A decision becomes `escalate` when:

- the attempts are used up (`REMEDIATOR_MAX_TRIES`, default 3, which is also the Airflow
  task's `retries + 1`). Every re-run of any kind spends one; a `retry_after` delay
  postpones an attempt, it does not add one;
- the setting reached its ceiling: the last of its fixed steps, or a
  [relative step's](#how-a-setting-steps) cap;
- the same suggestion comes back;
- the new value would not fit on any node;
- the run was already re-run as-is as often as allowed (`REMEDIATOR_MAX_ASIS_RETRIES`,
  default 2, or the rule's `max_retries`);
- an as-is re-run recurs across runs: earlier runs of the same job failed with the same
  error type, on the same resource where the failure names one,
  `REMEDIATOR_MAX_RECURRENCES` times (default 3) within
  `REMEDIATOR_RECURRENCE_WINDOW_S` (default one day). A cap counted inside one run
  never stops a job whose every scheduled run fails once the same way;
- the job's outputs are declared unsafe to write twice and the failed attempt may have
  written something. This applies to a re-run of any kind
  ([re-run safety](rerun-safety.md)).

## Rules live in Postgres

55 error types and 67 rules in total, in the ledger and not in code:

```sql
UPDATE remediation_rules SET step_by = '{"factor": 2, "round": "1g", "ceiling": "128g"}'
  WHERE error_code = 'heap';
UPDATE remediation_rules SET delay_s = 900 WHERE error_code = 'source_missing';
UPDATE remediation_rules SET action = 'retry_after', delay_s = 300   -- instead of escalate
  WHERE error_code = 'pod_unschedulable';
```

### How a setting steps

An `adjust` rule moves its setting in one of two ways. It has exactly one of them.

**`step_by`, a relative step.** The next value is computed from the value the job ran
with, so a job of any size has a next step. Used for memory, memory overhead and
partition counts. Only for rules that raise a setting (`direction` `up`).

| Key | Meaning |
|---|---|
| `factor` or `add` | multiply the current value (`1.5`), or add to it (`3`, `"512m"`); one of the two |
| `round` | round the result up to a multiple of this (`"256m"`). Default: whole MiB for memory, whole numbers otherwise. Memory of 8g and more is rounded to whole GiB |
| `at_least` | a step never lands below this; a value far under it goes there in one step |
| `max_factor` | never past this many times the job's original value (or `at_least`, if the original was below it) |
| `ceiling` | never past this value |

The seeded heap rule doubles memory, rounding up to 256 MiB. An executor starting
at 8g gets 16g and then 32g, the limit of four times its original size.

| Setting (error type) | `step_by` |
|---|---|
| `executor.memory` (`heap`), `driver.memory` (`driver`) | factor 2, round 256m, max_factor 4, ceiling 64g |
| `driver.memoryOverhead` (`driver`, container killed) | factor 1.5, round 128m, at_least 512m, max_factor 4, ceiling 16g |
| `executor.memoryOverhead` (`jvm_overhead`) | factor 2, round 128m, max_factor 8, ceiling 16g |
| `spark.executor.pyspark.memory` (`python_mem`) | factor 2, round 128m, max_factor 4, ceiling 16g |
| `spark.sql.shuffle.partitions` (`skew_partition`, `disk_space`) | factor 2, at_least 200, max_factor 8, ceiling 20000 |

The original value is what the job had before the first change. It is stored with the
decision and with the override (`original_value`), so the cap is counted from the same
place on every later step, in this run and in later ones. An unset `memoryOverhead` is
taken as the value Spark gives it.

**`steps`, fixed values.** The setting moves to the next value in the list; the last one
is the ceiling, and a value already past every step is escalated. For settings with few
useful values or a hard limit: the Kryo buffer (`64m` to `512m`, it must stay under
2GB), the Arrow batch size, the broadcast threshold and timeouts, the S3 connection
pool, shuffle retries, the network timeout and `JDBC_NUM_PARTITIONS`.

Either way the new value is then checked against the largest node
([stop conditions](#stop-conditions)): a step the rule allows but no node can hold
stops the run.

## Kept settings

A verified setting is an override in `job_overrides`: every later run of the job is
submitted with it. It is not kept for ever. It is re-tested by submitting the first
attempt of a run with the value **one step back** toward the job's original value, when
either holds:

- `REMEDIATOR_STEPDOWN_AFTER_RUNS` runs in a row (default 5) completed with it. A failed
  attempt of any kind starts the count again;
- it has expired: `REMEDIATOR_OVERRIDE_TTL_DAYS` days (default 30) have passed since it
  was verified or last re-tested.

One step back undoes one step of the rule: 18g goes to 12g under the memory rule, 400
partitions to 200, a fixed-step setting to the step before. If that would pass the
original value, the step is the original itself, and the setting is simply not
submitted.

| The attempt with the lower value | What happens |
|---|---|
| completes | the lower value is kept from now on and re-tested later in the same way. If it was the original value, the override is deleted: the job runs on its own configuration again |
| fails, with any error | the decision is `adjust` back to the kept value and the run is re-run with it. The rule for that error is not asked: the attempt did not run with the settings known to work. The kept value is then *held*: no step back after completed runs, only at its next expiry |
| ends without being judged | the next attempt uses the kept value, which is held |

So an override that is still needed costs one failed attempt when it is first re-tested
and one more per expiry period; one that is no longer needed goes away a step at a
time. Expiry alone never removes a setting: an expired override still applies until a
step back has completed.

A step back is not tried

- for a job that may not be re-run: its outputs are declared `rerun_safe: no`, or are
  not declared and `REMEDIATOR_RERUN_UNKNOWN` is not `allow` (it is not, by default)
  ([re-run safety](rerun-safety.md)). The attempt could fail, and the run would stop;
- when the original value is not known (overrides kept before migration 10), or the rule
  that set the value is gone;
- on any attempt but a run's first, and for more than one setting in a run (the expired
  one first).

`REMEDIATOR_STEPDOWN_AFTER_RUNS=0` turns the first trigger off, and
`REMEDIATOR_OVERRIDE_TTL_DAYS=0` the second (for overrides verified from then on).

Every step back is a row in `override_stepdown`: the job and run, the setting, the kept
and the lower value, the original, why it was tried (`successes` or `expired`) and its
outcome (`succeeded`, `failed_same` when the attempt failed with the error type the
override came from, `failed_other`, `unobserved`). A failed one also has its failure
and an ordinary decision (`adjust`, with the reason).

```sh
remediator overrides list                    # every kept override
remediator overrides list --job skew_agg     # one job's; --json for the rows
remediator overrides clear skew_agg          # delete a job's kept overrides
remediator overrides clear skew_agg --setting executor.memory
```

```
job                              setting          original  current  since       successes  expires     note
airflow:local/spark_skew_agg/run executor.memory  640m      1g       2026-12-14  3          2027-01-13
```

`list` prints, per job and setting, the original value, the value later runs get, since
when, the runs in a row that completed with it, when it expires, and a note (held, due
for a step back, the last step back's outcome). `clear` deletes the kept overrides of
one job, so its next run starts from its own configuration; do it after folding the
value into the job. A name used by several jobs needs `--workflow` (the DAG) or
`--scheduler`.

## What is recorded around a decision

The first version of [ontology.md](ontology.md) (section 8) is built. The rules still
decide exactly as above; this records what a later judge needs:

- **Identity.** A job is (scheduler deployment, DAG, task), not its name; a run adds the
  DAG run id and map index; a failure is keyed by the SparkApplication's uid. An attempt
  Airflow gives no run id for is not judged and gets no overrides.
- **One decision per failure.** A decision has an id, is written once, and judging the
  same failure again returns it. The decision, its outcome row and its override are one
  transaction. The next attempt stores the id of the decision it executes and every
  setting it was submitted with.
- **Outcomes** are states: `pending`, then `succeeded`, `failed_same` or `failed_other`;
  `unobserved` when nothing came inside the window (`make outcomes` closes those);
  `not_run` for an escalation. Only the three results are ever counted.
- **Declared write targets** (`config/job_outputs.yaml`, loaded with `make outputs`):
  which tables a job writes and whether a re-run is safe (`yes`, `no`, `unknown`; a job
  that is not listed is `unknown`). The rules read it before any re-run
  ([re-run safety](rerun-safety.md)).
- **`commit_conflict` grouping.** If other jobs that write the same declared target
  failed with a commit conflict in the 10 minutes before, the failures are put in one
  *suspected* incident with a confidence, and only one alert is sent for the group: logged,
  and posted to Slack or a webhook when configured ([notify.md](notify.md);
  `Decision.incident_id`, `Decision.alert`). The group never changes a decision.
- **Jev in shadow mode.** A model scores the rule's answer and one alternative; the
  score is stored and nothing reads it ([jev.md](jev.md)).
- **The graph.** While a failure is judged, its lineage is written (the tables its plan
  read and wrote, the catalog, object store and node it used, the scheduler's task
  dependencies and Assets) and six questions are asked as of that moment
  ([ontology.md](ontology.md), 8.1): did other writers of the table just lose commits
  (Q1), did an upstream run fail or not arrive (Q2), is a shared resource failing for
  other jobs (Q3), what followed each action before (Q4), is the failure already in a
  group (Q5), which failures look alike (Q6). Two things can change a decision, both
  towards caution: a failed upstream run turns a re-run of a job that misses its input into
  an escalation, and an outage or a late upstream turns an immediate re-run into a bounded
  wait. An outage is one incident and one alert. The answers also go to Jev as
  categories and counts. `REMEDIATOR_GRAPH=off` turns it off.

## Three parts

| Part | Knows about | Code |
|---|---|---|
| **Core** | attempts, rules, overrides, stop conditions | `core.py`, `rules.py`, `ledger.py` |
| **Job type** | where a failed job's evidence is and how to classify it | `jobtypes/spark/` |
| **Scheduler adapter** | how the scheduler names a run and asks "retry?" | `adapters/airflow*.py` |

The core identifies an attempt by a `RunIdentity` (scheduler, workflow, task, run id, map
index, attempt; `job` is a label) and offers three calls. An adapter only translates:

```python
settings = core.overrides_for(run)            # before submitting: {target_path: value};
                                              # also records the attempt as submitted
core.record_attempt(run, settings, succeeded) # after the attempt ended
decision = core.judge(run)                    # after a failure: what to do next, and why
```

An attempt the scheduler ended itself, because its deadline passed, is judged with a
reason and then stopped ([hangs](hangs.md)):

```python
decision = core.judge(run, signal="timeout")  # collect from the job as it still runs
core.stop_unit(run)                           # then stop it; a job that ended is kept
```

`decision.action` is one of the four actions; `decision.retry` is false exactly for
`escalate`, `decision.applied` holds the one changed setting of an `adjust`, and
`decision.delay_s` the wait of a `retry_after`. `decision.decision_id` is the stored
decision.

Spark and Airflow are the only full job type and adapter today (job type `airflow_task`
judges plain tasks from their logs, see [airflow.md](airflow.md)). Another scheduler
needs a new adapter; another kind of job needs a new job type (`jobtypes.JobType`) plus
its own rows in `error_types` and `remediation_rules`.

## Project structure

```
remediator/
  core.py         RunIdentity, judge, overrides_for, record_attempt, stop_unit, observe,
                  stop conditions, the re-run safety gate, the re-test of kept settings
  rules.py        rule engine: adjust (one lever, one step: fixed or relative), retry,
                  retry_after, escalate
  candidates.py   the concrete actions a failure could be answered with
  graph/          the knowledge graph over the ledger: plan (tables out of a Spark plan),
                  lineage (edges written at judgment time, OpenLineage and Iceberg
                  loaders), queries (Q1-Q6), context (caution, wait, facts for a model),
                  export (Mermaid, HTML), demo (a synthetic scenario), cli (`remediator graph`)
  shadow.py       what is sent to Jev (allow-list), scoring, thresholds
  jev.py          Jev client (typesafe.ai)
  advice.py       optional advice on escalation from an OpenAI-compatible chat endpoint
  jev_eval.py     labeled (failure, candidate) pairs from the ledger; replay and AUC
                  (the set itself is private: REMEDIATOR_JEV_EVAL)
  ledger.py       all SQL: identity, failures, decisions, outcomes, overrides and their
                  step-downs, incidents
  config.py       settings from the environment
  dbinit.py       db-init: the schema, migrations and seed applied to a Postgres
  sidejudge.py    the side judge: failures queued by a task in the async mode are
                  judged, stopped and re-run outside it (judge-pending)
  model.py        the small classifier: features, counts baseline, logistic regression,
                  the JSON model file; shadow only (train / eval / explain, label)
  spark_submit.py  `remediator spark-submit`: runs spark-submit from a task with the
                  kept and adjusted settings applied, and logs what the collector reads
  cli.py          the `remediator` command: db-init / collect / classify / reclassify /
                  judge / declare-outputs / outcomes / overrides (list, clear) /
                  observe (record only) / cleanup / judge-pending / jev-eval / graph
  jobtypes/       job-type boundary
    spark/          collector (Kubernetes; also reads and stops a job that is still
                    running), airflow_log (task log), classifier, patterns (failure
                    signatures by name), signals (fixed vocabulary), capacity check,
                    template (overrides set by path in a team's own SparkApplication)
    airflow_task/   a task that is not a Spark job
    tasklog.py      reading Airflow task logs (directory or airflow_api.py, the REST API)
  adapters/       scheduler adapters; airflow.py, airflow_spark.py, airflow_policy.py
                  (the cluster policy: attaches to tasks with no DAG change)
config/         declared write targets of jobs
docs/           these documents; ontology.md is the design, its first version is built
dags/           Airflow DAGs — one per job; plain_tasks.py for the cluster policy
tests/          unit tests and fixtures
infra/          cluster, manifests, SQL schema, migrations and seed, Airflow setup
images/spark/   Spark image
faults/         failure-reproduction jobs and their settings
data/           source data generation (DuckDB)
```
