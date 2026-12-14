# How it works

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
   changed so far, not only the last one. A `retry_after` delay is passed to Airflow as
   that retry's own delay.
5. **Stop** (the decision becomes `escalate`) when any [stop condition](#stop-conditions)
   holds.
6. **Keep what worked.** When a run succeeds, the settings it changed are marked verified
   and later runs of that job start with them. Settings from a run that stopped are not
   carried over.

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
- the setting reached its ceiling;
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

37 error types and 42 rules in total, in the ledger and not in code:

```sql
UPDATE remediation_rules SET steps = '["512m","1g","2g"]' WHERE error_code = 'heap';
UPDATE remediation_rules SET delay_s = 900 WHERE error_code = 'source_missing';
UPDATE remediation_rules SET action = 'retry_after', delay_s = 300   -- instead of escalate
  WHERE error_code = 'pod_unschedulable';
```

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
  *suspected* incident with a confidence, and only one alert is logged for the group
  (`Decision.incident_id`, `Decision.alert`). The group never changes a decision.
- **Jev in shadow mode.** A model scores the rule's answer and one alternative; the
  score is stored and nothing reads it ([jev.md](jev.md)).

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
                  stop conditions, the re-run safety gate
  rules.py        rule engine: adjust (one lever, one step), retry, retry_after, escalate
  candidates.py   the concrete actions a failure could be answered with
  shadow.py       what is sent to Jev (allow-list), scoring, thresholds
  jev.py          Jev client (typesafe.ai)
  jev_eval.py     labeled (failure, candidate) pairs from the ledger; replay and AUC
                  (the set itself is private: REMEDIATOR_JEV_EVAL)
  ledger.py       all SQL: identity, failures, decisions, outcomes, overrides, incidents
  config.py       settings from the environment
  dbinit.py       db-init: the schema, migrations and seed applied to a Postgres
  cli.py          the `remediator` command: db-init / collect / classify / reclassify /
                  judge / declare-outputs / outcomes / observe (record only) / jev-eval
  jobtypes/       job-type boundary
    spark/          collector (Kubernetes; also reads and stops a job that is still
                    running), airflow_log (task log), classifier, patterns (failure
                    signatures by name), signals (fixed vocabulary), capacity check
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
