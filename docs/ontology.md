# Ontology and knowledge graph for failure judgment

Status: design, third revision. The first version (section 8) is implemented, and so is a
first graph layer on top of it (section 8.1: lineage written at judgment time, the six
questions of section 1 as code, graph facts for Jev, an export and a synthetic demo). What
is still only a target shape is listed under "Deferred" in section 8. The README and the
other documents here say what it does and where it stops.
Statements about a production setup are marked **(assumption)**; the only setup this repo
knows is the local k3d stack.

## 1. Purpose and scope

Today each failed attempt is judged alone: collect its signals, classify them into one of
37 error types, follow the rule for that type. That is right when the cause sits inside
the job (a heap too small). It says nothing when the cause is shared:

- Three jobs write the same Iceberg table and lose commits to each other.
- An upstream DAG is late and every downstream job fails with `source_missing`.
- The catalog is down and twenty jobs fail in the same minute.

The graph adds the two things a single failure does not carry: **what the job shares with
other jobs** (tables, catalog, object store, nodes, upstream tasks) and **what happened
before** (which action was taken, and what followed).

### Questions the graph must answer

| # | Question | Pattern |
|---|---|---|
| Q1 | Did other jobs writing the same table fail with a commit conflict just before this one? | Failure → Job —writes→ Dataset ←writes— Job ← earlier Failure |
| Q2 | Does this failure follow from an upstream run that is late or failed? | Job —reads→ Dataset ←writes— Job → the Run for the same data interval |
| Q3 | Is a catalog, object store or node failing for everyone who uses it? | recent Failures whose jobs or attempts reach the same Infra node |
| Q4 | What followed each action for this error type: on this job, on similar jobs, overall? | Failure → Decision → Execution → Outcome |
| Q5 | Is this failure probably part of a group that was already reported? | Failure —member_of→ Incident |
| Q6 | Which failures look like this one? | Failures sharing the same set of Signal keys |

### Out of scope

- Replacing the classifier or the rules. The graph adds context; the rule for the error
  type stays the default answer.
- Column-level lineage, data quality, cost optimisation. Hang detection is built
  outside the graph ([hangs.md](hangs.md)): a timed-out attempt is a Failure like
  any other, with the signal `task.timeout`.

## 2. Classes (nodes)

```mermaid
flowchart LR
  subgraph structure ["Structure"]
    J[Job] -->|writes / reads| D[Dataset]
    D -->|registered_in / stored_in| I[Infra]
    J -->|scheduled_as| T[SchedulerTask]
    T -->|depends_on| T
  end
  subgraph events ["Events"]
    J -->|has_run| R[Run] -->|has_attempt| A[Attempt]
    A -->|occurred_on| I
    A -->|failed_with| F[Failure]
    F -->|has_signal| S[Signal]
    F -->|member_of| N[Incident]
    F -->|has_candidate| CA[Candidate]
    CA -->|judged_by| G[Judgment]
    F -->|decided| DE[Decision]
    DE -->|chose| CA
    DE -->|executed_as| A
    DE -->|resulted_in| O[Outcome]
  end
  subgraph types ["Type level"]
    F -->|classified_as| C[Cause]
    C -->|remediated_by| RT[Action template]
    RT -->|adjusts| K[Setting]
    CA -->|from_template| RT
  end
```

| Class | What one node is | Key properties |
|---|---|---|
| **Job** | one schedulable job in one place | internal `job_id`; `job_name` (a label), `job_type` (`spark`, …), `job_kind` (`batch` \| `streaming`); external identity, see 2.1 |
| **Run** | one scheduled run of a job | internal `job_run_id`; external run id, map index, data interval |
| **Attempt** | one try within a run, and the unit it submitted | internal `attempt_id`; try number, generation; unit identity (cluster, namespace, uid); `state`, times, `duration_s`, `core_hours`; the settings it actually ran with; the Decision it executes |
| **Failure** | a failed attempt as collected | `failure_id`, `failed_at`, `collected_at`, config snapshot, raw evidence |
| **Signal** | one observed fact about a failure | `kind` (`exit_code`, `exception`, `error_condition`, `pod_status`, `log_flag`, `plan_op`, `stage_shape`), `key` from a fixed vocabulary, `value`, `source` |
| **Cause** | an error type: what the evidence looks like | `error_code`, `failure_mode`, `job_type`, `retryable`, `scope_hint`, `provenance` (`reproduced` \| `by_name`) |
| **Action template** | a rule: what may be done for an error type | `kind` (`adjust` \| `retry` \| `retry_after` \| `escalate`), condition, priority, caps |
| **Setting** | a knob | `target_path`, `job_type`, `direction`, `steps` (the last is the ceiling) |
| **Candidate** | one concrete action for one failure | kind, `target_path`, from/to, `delay_s`; a copy of the template it came from |
| **Judgment** | one judge's answer about one candidate | `judge` (`rule` \| `jev` \| `human`), version, `score` 0..1 (Jev) or yes/no (human), context shown |
| **Decision** | what was decided for a failure; immutable | `decision_id`, chosen Candidate or `escalate`, `decided_by`, policy version, mode, reason |
| **Outcome** | what was observed after a Decision | `status`, see 2.2; plus separate labels, see 6.2 |
| **Dataset** | a table or path a job reads or writes | `kind` (`iceberg_table` \| `path` \| `jdbc_table`), `identifier` |
| **Infra** | a shared resource | `kind` (`catalog` \| `object_store` \| `k8s_node` \| `k8s_namespace` \| `registry`), `name` |
| **SchedulerTask** | a task in a scheduler | scheduler instance, workflow id, task id |
| **Incident** | an *inferred* group of failures | basis (resource, window, signals), `confidence`, `status` |

`job_type` and `job_kind` stay on Job and Cause as today, so another job type adds its own
Causes, Settings and Signal kinds without a new class. Streaming is not designed here.

Three notes on meaning:

- **Cause is a classification, not a root cause.** `error_code` says what the evidence
  looks like. Why it happened is a hypothesis that may be attached later with a
  confidence. `scope_hint` (`job` \| `dataset` \| `infra` \| `code`) only says where to
  look first for neighbours. It is not a fact: `executor_lost` or `shuffle_fetch` can be a
  shared node problem, and `source_missing` can be one partition or one upstream run.
- **Incident is a guess.** It groups failures by shared resource, time window and
  signals, with a confidence and a status (`suspected` \| `confirmed` \| `rejected` \|
  `closed`). Its first use is to send one alert instead of N. Membership does not mean the
  failures share an action or a score: each failure is still judged on its own.
- **Signal keys come from a fixed vocabulary**, e.g. `exit_code=137`,
  `exception=CommitFailedException`, `pod.waiting_reason=ImagePullBackOff`. The sorted set
  of keys is a failure's *signature* (Q6). Free text is not a Signal.

### 2.1 Identity

Today an attempt is `(job, run_key, attempt)`, where `job` is a name the DAG passes in and
`run_key` is the Airflow run id, or the literal `unknown` when the context has none
(`adapters/airflow.py`). That is not unique: the same job name used by two DAGs, a mapped
task, or two Airflow deployments writing to one ledger would share history and overrides.

Each level gets an internal key and keeps the external ids it was built from:

| Level | Internal key | External ids (unique together) |
|---|---|---|
| Job | `job_id` | scheduler instance, workflow id (Airflow `dag_id`), task id |
| Run | `job_run_id` | `job_id`, external run id (Airflow run id), map index (−1 when not mapped) |
| Attempt | `attempt_id` | `job_run_id`, try number, generation |
| Unit (on Attempt) | — | cluster, namespace, uid; name kept as a label |

- *Scheduler instance* names one deployment (`airflow:prod-a`). A job run by hand has the
  instance `manual` and its name as task id.
- *Generation* separates a run that was cleared and started again, if the scheduler
  restarts its try numbers. Airflow 3 does not (verified on the cluster): generation stays
  0, and a re-run is guarded by the try number instead ([rerun-guarantee.md](rerun-guarantee.md)).
- The *data interval* is stored on the Run. It defines "the same input" (6.2) and is the
  key for finding the matching upstream run (Q2).
- The unit of a Spark attempt is a SparkApplication. Its name is unique only inside one
  namespace of one cluster and can be reused after deletion; its uid cannot.
- A failure collected from outside (the CLI, the safety net) that does not match exactly
  one Attempt keeps `attempt_id` NULL. It is stored and classified, never decided on and
  never counted in outcomes.

What this changes in the ledger is listed in section 4.

### 2.2 From rule to outcome

Four things were one word ("Action") in the first draft. They are different rows:

| Thing | Example | Lifetime |
|---|---|---|
| **Template** | rule 12: for `heap`, raise `executor.memory` one step | edited in place by a human |
| **Candidate** | for failure 831: `executor.memory` 640m → 1g, from rule 12 as it was then | created at judgment, never changed |
| **Decision** | for failure 831: candidate 2, decided by `rule`, policy 3 | one per failure, never changed |
| **Execution** | attempt 4410 ran for decision 977 with these settings, submitted at 03:07 | the Attempt row |

The Decision gets its id when it is made. The next submit reads that id and stores it on
the Attempt together with what was really submitted: the full set of settings (all
overrides, not only the one this decision added) and the real submit time, so the real
delay is known. The link is written, not inferred. Today it is inferred:
`runs.parent_failure_id` is computed from override origins and the previous failure, and
a later write can replace it.

An Outcome belongs to a Decision and has one status:

```mermaid
stateDiagram-v2
  [*] --> pending: decision made
  pending --> succeeded: its attempt completed
  pending --> failed_same: failed, same error_code and failure_mode
  pending --> failed_other: failed otherwise
  pending --> unobserved: no result inside the window
  pending --> cancelled: run cleared or stopped by a person
  [*] --> not_run: decision was escalate
```

Only `succeeded`, `failed_same` and `failed_other` are results. `pending`, `unobserved`,
`cancelled` and `not_run` are never counted as failures of the action.

When several adjustments pile up in one run, the success belongs to the *set* of settings
the last attempt ran with, which the Execution records. It is not credited to the last
knob alone.

### 2.3 Re-run safety

Every action except `escalate` runs the whole job again. Whether that is safe after a
partial write depends on the job and its output, not on the error type. It is recorded on
the `writes` edge, per (Job, Dataset):

| Property | Values |
|---|---|
| `write_mode` | `append` \| `overwrite_partition` \| `merge` \| `unknown` |
| `rerun_safe` | `yes` \| `no` \| `unknown` (default) |
| `commit_check` | how to tell whether the failed attempt already committed, or `none` |

A job is re-run safe only if its outputs are declared and every one is `yes`.

- **A decision made by a model needs it.** This includes a "more careful" one such as
  `retry` turned into `retry_after`: it is still a re-run the rule did not choose. If the
  outputs are undeclared, `unknown` or `no`, the failure goes to a human with the
  suggestion attached.
- **The rule path checks it for jobs declared `no`.** A rule's re-run of such a job
  becomes `escalate`, unless the failed attempt shows it had not reached its write
  ([rerun-safety.md](rerun-safety.md)). `unknown` is a setting, `REMEDIATOR_RERUN_UNKNOWN`:
  `escalate` (the default) treats it like `no`, `allow` re-runs as before. The same hold
  applies when the declaration cannot be read, when judging raises and when a failure
  cannot be queued. The decision stores the safety it saw and
  why it refused or allowed (`decision.rerun_safe`, `decision.rerun_refused`,
  `decision.rerun_evidence`).
- **A model's adjustment is not promoted by itself.** Today a setting that a run
  succeeded with applies to every later run. A setting that came from a model's decision
  stays with its own run until a person reviews it.

## 3. Relations (edges)

Cardinality is source : target.

| Edge | From → To | Card. | Properties |
|---|---|---|---|
| `scheduled_as` | Job → SchedulerTask | 1:1 | |
| `depends_on` | SchedulerTask → SchedulerTask | N:M | `source` (`dag` \| `asset`) |
| `writes` | Job → Dataset | N:M | `valid_from`, `valid_to`, `source`, re-run safety (2.3) |
| `reads` | Job → Dataset | N:M | `valid_from`, `valid_to`, `source` |
| `registered_in`, `stored_in` | Dataset → Infra | N:1 | |
| `has_run` | Job → Run | 1:N | |
| `has_attempt` | Run → Attempt | 1:N | |
| `occurred_on` | Attempt → Infra | N:M | one row per pod: role, pod name, time |
| `failed_with` | Attempt → Failure | 1:0..1 | |
| `has_signal` | Failure → Signal | 1:N | |
| `classified_as` | Failure → Cause | N:1 | `failure_mode`, classifier version |
| `remediated_by` | Cause → Action template | 1:N | priority, condition |
| `adjusts` | Action template → Setting | N:0..1 | only for `adjust` |
| `has_candidate` | Failure → Candidate | 1:N | |
| `from_template` | Candidate → Action template | N:1 | with a copy of the rule |
| `judged_by` | Candidate → Judgment | 1:N | one per judge and version |
| `decided` | Failure → Decision | 1:0..1 | |
| `chose` | Decision → Candidate | N:0..1 | none for `escalate` |
| `executed_as` | Decision → Attempt | 1:0..1 | |
| `resulted_in` | Decision → Outcome | 1:1 | |
| `member_of` | Failure → Incident | N:M | `confidence`, `method` (`rule` \| `human`) |
| `about` | Incident → Dataset \| Infra | N:1 | |
| `propagated_from` | Failure → Failure \| Run | N:0..1 | a hypothesis: `confidence`, `method` |

A job that reads a table another job writes *may* depend on it. That overlap is a hint
for where to look, not a `depends_on` edge: it does not say which run produced the data
this run needed.

## 4. Mapping from today, and what the ledger must change

| Node / edge | In the ledger today | Gap |
|---|---|---|
| Job | `job_name` text in `failures`, `runs`, `job_overrides` | no table; the name is not unique across DAGs or deployments |
| Run | `(job_name, run_key)`; `run_key` may be `unknown` | no table, no map index, no data interval |
| Attempt, unit | `runs`: one row per attempt, `run_id` = SparkApplication name | no namespace, cluster or uid; `started_at` only inside `failures.raw` |
| Failure | `failures`, unique on `app_name` | see below |
| Signal | `failures.evidence[]` (free text), `raw`, `failure_executors`, `failure_stages` | no stable keys |
| Cause | `error_types`; `failures.error_code`, `failure_mode` | no `scope_hint`, `provenance`, classifier version |
| Template, Setting | `remediation_rules` | edited in place, so `rule_id` does not say what the rule was at the time |
| Candidate | `failures.suggest_path/from/to`, `action`, `delay_s`: the rule's one | one per failure only |
| Judgment | `failures.rule_id` | no score, no other judge |
| Decision | `failures.decision`, `decision_reason` | no id; can be updated |
| Execution | `runs.applied_overrides`, `runs.parent_failure_id` | link inferred and replaceable |
| Outcome | the child run's `state`; `job_overrides.succeeded_at` | no pending / unobserved / cancelled |
| Dataset, `writes`, `reads` | nothing stored | new |
| SchedulerTask, `depends_on` | `runs.submitted_by` only; `dag_id`, `task_id` not stored | new |
| Infra, `occurred_on` | `failure_executors.pod_name`; the node is not collected | new |
| Incident | nothing | new |

### Changes to existing tables

1. **`failures.app_name UNIQUE`** → unique on the unit identity (cluster, namespace, uid).
   `app_name` stays as a label. `failures` gains `attempt_id` and `job_id`.
2. **`job_overrides` key** `(job_name, target_path, run_key)` → `(job_id, target_path,
   job_run_id)`. It also gains the Decision it came from and a review state (2.3).
3. **`run_key = 'unknown'`** goes away. An attempt without a run id is not judged; it
   must not share overrides with every other such attempt.
4. **The unit name** is built from `job + sha1(run_key) + attempt`
   (`jobtypes/spark/__init__.py`). It has to be built from the full Attempt identity,
   or two mapped task instances submit under the same prefix.
5. **`runs.parent_failure_id`** is replaced by `decision_id`, written at submit (2.2).
6. **`store_failure` returns no id** when the row already exists. It must always return
   the failure's id, so a repeated judgment finds its earlier decision.
7. **`make reclassify` overwrites** `error_code`. The classifier version must be stored
   with each classification, or older candidates and judgments refer to a label the
   failure no longer has.

### Sources for the new data

| Data | Source | State |
|---|---|---|
| `dag_id`, `task_id`, map index, data interval | the Airflow task context the adapter already receives | cheap; first version |
| Write targets and their re-run safety | declared per job, in the DAG or a small file | first version; a person knows this, no parser does |
| Tables read / written, automatically | the Spark plan, an OpenLineage listener, or Iceberg snapshot metadata | later. The collector keeps only plan operator names of the *failed* query; whether they name tables reliably is **unverified**. Snapshots only show commits that succeeded. |
| Upstream state | Airflow, by the same data interval and task mapping | later; today nothing stores it |
| Catalog and object store of a job | the job's Spark conf, if set there **(assumption)** | later |
| Node of each pod | `spec.nodeName` from the pod list the collector already reads | later; must be captured at collection |

If production submits with `spark-submit` and not spark-operator **(unknown)**, there is
no SparkApplication object: the unit identity and pod selection need another source.

## 5. Storage

**The existing Postgres `ops` database, with typed tables and foreign keys.** No generic
node/edge tables, no Apache AGE and no graph database to start with.

- Most of the graph already is tables with foreign keys (section 4).
- The questions are fixed joins of two or three hops inside a time window. Nothing needs
  variable-length paths.
- Decisions, overrides and outcomes must be consistent with each other. Foreign keys give
  that; a generic edge table does not.
- The volume is small, and it is one system fewer to run.

This was decided when the graph layer was built (section 8.1): typed tables for what the
ledger already has, a few new edge tables, and two views that read all of it as nodes and
edges. Generic `node`/`edge` tables, or AGE (openCypher inside Postgres), become worth it when
many new relation kinds arrive faster than tables can be designed. If that happens, an
edge's key must include its source and observation time: a key of only
(from, relation, to) keeps one row where there were several pods or several observations.
A separate graph database is worth it only when queries need long or unbounded paths, or
graph algorithms, or take longer than a judgment may take.

### Draft DDL (sketch; the migration that was built differs, see 8.1)

```sql
-- Identity (2.1)
CREATE TABLE job (
  job_id        bigserial PRIMARY KEY,
  scheduler     text NOT NULL,           -- instance: 'airflow:prod-a', 'manual'
  workflow_id   text NOT NULL,           -- Airflow dag_id
  task_id       text NOT NULL,
  job_name      text NOT NULL,           -- label
  job_type      text NOT NULL,
  job_kind      text NOT NULL CHECK (job_kind IN ('batch','streaming')),
  UNIQUE (scheduler, workflow_id, task_id)
);
CREATE TABLE job_run (
  job_run_id      bigserial PRIMARY KEY,
  job_id          bigint NOT NULL REFERENCES job,
  external_run_id text   NOT NULL,       -- Airflow run id; never 'unknown'
  map_index       int    NOT NULL DEFAULT -1,
  interval_start  timestamptz,
  interval_end    timestamptz,
  UNIQUE (job_id, external_run_id, map_index)
);
CREATE TABLE attempt (                   -- today's `runs`
  attempt_id     bigserial PRIMARY KEY,
  job_run_id     bigint NOT NULL REFERENCES job_run,
  try_number     int    NOT NULL,
  generation     int    NOT NULL DEFAULT 0,
  decision_id    bigint,                 -- REFERENCES decision: the decision it executes
  settings       jsonb,                  -- everything it was really submitted with
  submitted_at   timestamptz,
  unit_cluster   text, unit_namespace text, unit_uid text, unit_name text,
  state          text, ended_at timestamptz, duration_s numeric, core_hours numeric,
  UNIQUE (job_run_id, try_number, generation),
  UNIQUE (unit_cluster, unit_namespace, unit_uid)
);
CREATE INDEX attempt_decision_idx ON attempt (decision_id);
-- failures: + attempt_id REFERENCES attempt (NULL = unmatched), + job_id, + classifier_ver;
--           unique on (unit_cluster, unit_namespace, unit_uid) instead of app_name;
--           indexes (job_id, failed_at) and (error_code, failed_at).

-- Structure
CREATE TABLE dataset (
  dataset_id bigserial PRIMARY KEY,
  kind       text NOT NULL,              -- iceberg_table | path | jdbc_table
  identifier text NOT NULL,              -- catalog.namespace.table
  UNIQUE (kind, identifier)
);
CREATE TABLE job_output (                -- the `writes` edge
  job_id       bigint NOT NULL REFERENCES job,
  dataset_id   bigint NOT NULL REFERENCES dataset,
  valid_from   timestamptz NOT NULL,
  valid_to     timestamptz,              -- NULL = still valid
  source       text NOT NULL,            -- declared | plan | openlineage
  write_mode   text NOT NULL DEFAULT 'unknown',
  rerun_safe   text NOT NULL DEFAULT 'unknown' CHECK (rerun_safe IN ('yes','no','unknown')),
  commit_check text,
  PRIMARY KEY (job_id, dataset_id, source, valid_from)
);
CREATE INDEX job_output_dataset_idx ON job_output (dataset_id);

-- Evidence
CREATE TABLE signals (
  failure_id bigint NOT NULL REFERENCES failures ON DELETE CASCADE,
  key        text   NOT NULL,            -- from the fixed vocabulary
  kind       text   NOT NULL,
  value      text,
  source     text   NOT NULL,            -- cr | pod | log | history
  PRIMARY KEY (failure_id, key)
);
CREATE INDEX signals_key_idx ON signals (key);

-- Judgment (2.2)
CREATE TABLE candidate (
  candidate_id  bigserial PRIMARY KEY,
  failure_id    bigint NOT NULL REFERENCES failures,
  candidate_key text   NOT NULL,         -- normalised: kind|target_path|to|delay_s
  kind          text   NOT NULL CHECK (kind IN ('adjust','retry','retry_after')),
  target_path   text, from_value text, to_value text, delay_s int,
  rule_id       int,
  rule_snapshot jsonb  NOT NULL,         -- the rule as it was
  position      int    NOT NULL,         -- order from generation; 1 = the rule's answer
  eligible      boolean NOT NULL,        -- result of the code checks (6.3)
  ineligible_reason text,
  UNIQUE (failure_id, candidate_key)
);
CREATE TABLE judgment (
  judgment_id    bigserial PRIMARY KEY,
  candidate_id   bigint NOT NULL REFERENCES candidate,
  judge          text   NOT NULL CHECK (judge IN ('rule','jev','human')),
  judge_version  text   NOT NULL,        -- model id, or who
  prompt_version text   NOT NULL DEFAULT '',
  score          real CHECK (score BETWEEN 0 AND 1),   -- Jev
  answer         text CHECK (answer IN ('yes','no')),  -- human
  status         text NOT NULL CHECK (status IN ('ok','timeout','malformed','error')),
  context        jsonb,                  -- exactly what was sent (6.1)
  context_as_of  timestamptz NOT NULL,   -- no fact in it is newer than this
  cost_usd       numeric(12,8), latency_ms int,
  created_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (candidate_id, judge, judge_version, prompt_version)
);
CREATE TABLE cascade_policy (
  policy_id serial PRIMARY KEY,
  scope     text NOT NULL DEFAULT 'all', -- 'all' or an error_code
  t_reject  real NOT NULL,
  t_accept  real NOT NULL,
  mode      text NOT NULL CHECK (mode IN ('shadow','suggest','auto')),
  active    boolean NOT NULL DEFAULT false,
  tuned_on  text,
  CHECK (0 <= t_reject AND t_reject < t_accept AND t_accept <= 1)
);
CREATE UNIQUE INDEX cascade_policy_one_active ON cascade_policy (scope) WHERE active;

CREATE TABLE decision (                  -- insert only
  decision_id   bigserial PRIMARY KEY,
  failure_id    bigint NOT NULL UNIQUE REFERENCES failures,  -- the idempotency key
  action        text   NOT NULL CHECK (action IN ('adjust','retry','retry_after','escalate')),
  candidate_id  bigint REFERENCES candidate,                 -- NULL for escalate
  decided_by    text   NOT NULL CHECK (decided_by IN ('rule','jev','human')),
  policy_id     int REFERENCES cascade_policy,
  mode          text   NOT NULL,
  reason        text   NOT NULL,
  suggestion_id bigint REFERENCES candidate,   -- what Jev would have chosen
  decided_at    timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE outcome (
  decision_id      bigint PRIMARY KEY REFERENCES decision,
  status           text NOT NULL CHECK (status IN ('pending','succeeded','failed_same',
                     'failed_other','unobserved','cancelled','not_run')),
  observe_until    timestamptz,          -- end of the observation window
  observed_at      timestamptz,
  output_check     text,                 -- passed | failed | none
  appropriate      text,                 -- human label: yes | no; NULL = not reviewed
  safety_violation text,                 -- e.g. duplicate_write, cap_exceeded; NULL = none seen
  env              text NOT NULL         -- production | reproduction
);
-- job_overrides: key (job_id, target_path, job_run_id); + decision_id;
--                + reviewed_by, reviewed_at (needed before a model's value applies to later runs).

-- Incident: an inferred group
CREATE TABLE incident (
  incident_id bigserial PRIMARY KEY,
  error_code  text NOT NULL,
  dataset_id  bigint REFERENCES dataset, -- what it is about
  status      text NOT NULL CHECK (status IN ('suspected','confirmed','rejected','closed')),
  confidence  real,
  opened_at   timestamptz NOT NULL, closed_at timestamptz
);
CREATE TABLE incident_member (
  incident_id bigint NOT NULL REFERENCES incident,
  failure_id  bigint NOT NULL REFERENCES failures,
  method      text   NOT NULL,           -- rule | human
  confidence  real,
  PRIMARY KEY (incident_id, failure_id)
);
```

Q1 in this schema, as it would run when failure `$1` is judged at time `$2`:

```sql
-- Earlier commit_conflict failures of other jobs that write a table this job writes.
SELECT o.failure_id, o.job_id, w1.dataset_id, o.failed_at
FROM failures f
JOIN job_output w1 ON w1.job_id = f.job_id
                  AND w1.valid_from <= f.failed_at
                  AND (w1.valid_to IS NULL OR w1.valid_to > f.failed_at)
JOIN job_output w2 ON w2.dataset_id = w1.dataset_id AND w2.job_id <> f.job_id
JOIN failures o    ON o.job_id = w2.job_id
                  AND o.error_code = 'commit_conflict'
                  AND o.failed_at >  f.failed_at - interval '10 minutes'   -- placeholder
                  AND o.failed_at <= f.failed_at                           -- the past only
                  AND o.collected_at <= $2                                 -- had arrived
                  AND w2.valid_from <= o.failed_at
                  AND (w2.valid_to IS NULL OR w2.valid_to > o.failed_at)
WHERE f.failure_id = $1 AND f.error_code = 'commit_conflict';
```

### Write path

Today `store_failure`, `write_override`, `record_decision` and `record_run` each commit on
their own, so a crash between them leaves a decision without its override or the reverse.
The order becomes:

1. Collect and classify. No transaction.
2. Store the failure, keyed by unit identity. Always get its `failure_id` back.
3. If a `decision` exists for that failure, return it. A repeated call changes nothing.
4. Build candidates and run the code checks on all of them (6.3).
5. Call Jev, **outside any transaction**, with a timeout. Store each answer under its
   unique key, so a repeated call does not ask twice.
6. One short transaction: insert the `decision`, its `outcome` row (`pending` or
   `not_run`) and, for `adjust`, the override. A conflict on `failure_id` means another
   call decided first: read that decision and return it.
7. At submit, the Attempt stores the `decision_id` and what it was submitted with.

Only the scheduler's retry hook (`judge()`) decides. The safety net, `reclassify` and the
CLI collect and classify but create no candidates, call no model and make no decision.
Today `_suggest()` serves both paths and receives no run identity, so the model step
cannot simply be put inside it.

### Retention

| Kind | Examples | Keep |
|---|---|---|
| Raw evidence | `failures.raw`, `error_text`, config snapshot | short; contains values from logs and configuration |
| Model context | `judgment.context` | as long as thresholds are tuned on it; it holds only what 6.1 allows |
| Structured record | signals, candidates, judgments, decisions, outcomes | long |
| Aggregates | counts per (error type, action) | indefinitely |

Raw evidence is removed by clearing columns, not rows, so the structured record keeps its
foreign keys. The periods are the owner's to set (section 9).

## 6. How Jev uses the graph

What is known about Jev comes from the owner's benchmark
([jev-rag-cost-benchmark](https://github.com/DE-Dobby/jev-rag-cost-benchmark)): it answers
a yes/no question with a probability, cheaply and in about 0.2s; it was overconfident in
the middle of its range; it reads the question wording literally. What worked there: ask
Jev first, send only ambiguous cases to a mid-priced model, store every answer so
thresholds can be re-tuned. That was hallucination detection on English text. That it
carries over to failure judgment is **an assumption to be tested**, in shadow mode.

Here only Jev is available, so there is no second model. (A small classifier trained
on the ledger is designed separately in [classifier.md](classifier.md).) The cascade is
**rule → Jev → human**: an ambiguous Jev score is not passed to another model.

**Jev never writes an action. It scores candidates that code produced from the rules.**

```mermaid
flowchart TD
  F[failed attempt] --> CL["collect + classify"]
  CL --> CG["candidates from the rules"]
  CG --> EL["code checks: allowed, caps, re-run safety"]
  EL --> JV["Jev: one score per eligible candidate"]
  JV -->|"score ≥ t_accept"| ACC[accepted]
  JV -->|"score ≤ t_reject"| REJ[rejected]
  JV -->|in between| AMB["ambiguous: rule's answer,<br/>or a human in auto"]
  ACC --> PICK["first accepted, in policy order"]
  PICK --> CHK["code checks again + stop conditions"]
  CHK --> DEC[decision]
  REJ -->|nothing accepted| DEC
  AMB --> DEC
  DEC --> OUT[outcome]
  OUT -.->|"labels, counts"| CG
```

### 6.1 What may be sent to a model

The collector holds Spark conf, environment values and exception messages. None of that
leaves by default. The context is built from an allow-list:

| Sent | Not sent |
|---|---|
| `error_code`, `failure_mode`, provenance of the rule | `error_text`, exception messages, any log line |
| Signal keys from the fixed vocabulary | conf and env values other than the candidate's own knob |
| counts, ratios, numbers in buckets | job, DAG, table, path, host, pod and user names |
| attempt number, caps, the candidate (knob, from, to, delay) | anything not on the left |

Names are replaced by aliases that mean something only inside one context (`job A`,
`table T1`). The same policy would hold for any other model added later.
`judgment.context` stores exactly what was sent, so it can be audited. Widening the allow-list is a decision
of the owner, not of the prompt author.

This also removes the injection path: no text written by a job reaches a model. And the
score is never the only gate: code checks the chosen candidate again (6.5), whatever it
scored.

### 6.2 What Jev is asked to predict

The score is the probability of **run success**, defined so that it can be observed:

- the next attempt of the **same run** (same data interval, so the same input), submitted
  for this decision,
- reaches `COMPLETED` **inside the observation window** (the delay, plus a bound on the
  job's run time; after that the outcome is `unobserved`, not failed),
- and passes the job's output check, where one is declared.

Run success is not the same as "the action was right": a retry can succeed although
waiting was pointless, and a run can succeed while writing its data twice. Three things
are therefore stored apart (`outcome`):

| Label | Source | Used for |
|---|---|---|
| run success (`status`, `output_check`) | observed | Jev's target; thresholds |
| appropriateness (`appropriate`) | a person, without seeing model scores | judging whether a mode may be opened |
| safety violation (`safety_violation`) | observed or reported | a veto on any automatic use |

### 6.3 Candidate generation

In this order:

1. **The rule's answer**: what `rules.choose()` returns for the current configuration.
   Position 1, always.
2. **Alternatives the rules allow now**: other rules of the same error type whose
   condition holds, each turned into its concrete next step by the same code; and, for an
   as-is re-run, the delays the rule lists as allowed. History never supplies a value: a
   setting or delay that worked before is used only if today's rules still produce it.
3. **Check each in code**: the ladder and ceiling, the capacity check, attempt and as-is
   caps, re-run safety (2.3), budgets. A candidate that fails is stored as not eligible
   and is not scored.
4. **Normalise** to `candidate_key`, **drop duplicates**.
5. **Cap** the list (at most five), keeping the order.

`escalate` is not a candidate and gets no score. It is the decision when nothing else is
selected.

### 6.4 Context

Only facts that existed when the judgment was made: failures already stored, outcomes
already final, write targets declared and valid at that time. Each context records its
`context_as_of`. A fact that cannot be known is written as `unknown`. It is never left
out and never assumed to be fine. The example is illustrative; its numbers are made up.

```text
FAILURE    job A, spark, batch, attempt 1 of 3
ERROR TYPE commit_conflict / commit_failed (rule known by name, not reproduced)
SIGNALS    exception=CommitFailedException; exit_code=1; no memory signal
THIS RUN   no earlier attempt
THIS JOB   commit_conflict, last 30 days: retry -> succeeded 3, failed_same 1, unobserved 1
SAME TABLE job A writes table T1 (declared). In the 10 minutes before this failure,
           2 other writers of T1 failed with commit_conflict
UPSTREAM   unknown
RE-RUN     outputs declared, re-run safe: yes
CANDIDATE  retry_after 120s
```

As built (prompt v2), the context is shorter than this sketch: the failure (error type,
signal keys, the numbers behind the classification as ranges), the candidate as one
sentence, and a track record per scope ("this exact change on this job: completed 2 of
3 times"). The sketch's layout, sent as raw counters with many `unknown`s, kept every
score within 0.1 of 0.5; `remediator/jev_eval.py` is how the two were compared, on a
labeled set built from the ledger that is kept privately (`REMEDIATOR_JEV_EVAL`), not in
the repository.

### 6.5 Question, output and decision

One call per candidate, each independent; the scores need not add up to 1.

> Given the failure above, will the next attempt of this run complete successfully if
> this action is taken: `<candidate>`? Answer with the probability.

Per candidate:

| Jev answer | Candidate becomes |
|---|---|
| score ≥ `t_accept` | accepted |
| score ≤ `t_reject` | rejected |
| in between | ambiguous |
| timeout, error, or not a number in [0, 1] | unresolved |

The active gate considers the rule's first, eligible candidate. A score
for a different delay carries no evidence about what would have happened on that
attempt, so it cannot select a different delay. When a judge has no answer for the
rule's candidate, the rule and its safety checks still apply.

| Rule's candidate | `shadow` | `suggest` | Approved `auto` |
|---|---|---|---|
| accepted | rule decides | rule decides | rule decides |
| ambiguous | rule decides | rule decides | escalate |
| rejected | rule decides | escalate | escalate |
| unresolved | rule decides | rule decides | rule decides |

A failure that the safety checks already held stays held in every mode.

Thresholds have no starting value worth writing down. They are chosen from stored
judgments with known outcomes, not by reading the score as a real probability.

### 6.6 Guardrails

- **Closed set.** Candidates come from the rules; no text from a model becomes an action
  or a value.
- **Code decides eligibility, twice**: before scoring and again on the selected
  candidate. A manipulated or wrong score cannot make an ineligible action run.
- **Re-run safety** is required for every model decision (2.3).
- **Not a model's to override**: an error type with `retryable = false`, or one whose
  rule escalates because a re-run is unsafe (`commit_state_unknown`), has no candidates.
- **Budgets** per job and per write target: attempts, concurrent re-runs, core-hours.
- **Modes open in order**: `shadow`, then `suggest`, then `auto` for one error type at a
  time. Each needs the evidence in section 7.

  **As built** (`remediator/promotion.py`, [judges.md](judges.md#promoting-a-judge-shadow-suggest-auto)):
  `remediator policy show|set|check|history|rollback` keeps the thresholds and
  history per error type and judge. To activate `auto`, a fresh replay of the rule's
  decisions must pass for the current environment, scorer and prompt versions.
  It requires enough reviewed, output-verified recoveries, no unsafe approvals or
  invalid outputs among accepted retries, and a net improvement over the rule.
  `--force` cannot waive these checks. See [judges.md](judges.md) for the criteria.

## 7. Write-back and evaluation

1. A decision is made and its outcome row starts as `pending` (or `not_run`).
2. The attempt that executes it ends, or the window closes: the status becomes final.
3. A person who resolves an escalation, or reviews a sample, records `appropriate` and
   any `safety_violation`.
4. Final outcomes appear in later contexts as counts and serve as labels for thresholds.

### Counts per (error type, action)

```text
rate = (succeeded + a) / (succeeded + failed_same + failed_other + a + b)
```

- `pending`, `unobserved`, `cancelled` and `not_run` are in neither side.
- One observation per run, and one per incident, so an outage with fifty retried jobs is
  not fifty proofs.
- `a`, `b` are a prior; a rule checked on a reproduction job starts firmer than one taken
  from documentation.
- Narrowest level with enough observations: (job, error type, action), then
  (error type, mode, action), then (error type, action).
- For an `adjust`, the observation is the run and the set of settings it ended with.
- Reproduction and production outcomes are counted apart (`outcome.env`).

It is a rate of "followed by success", not proof that the action caused it.

### What the stored data can and cannot show

Only the decided action has an outcome. The other candidates were never run, so their
scores cannot be checked against outcomes; and the decided ones were picked by the rule,
which biases the sample. Before any mode is opened:

- Fix the versions per evaluation: classifier, rules, prompt, Jev, policy. Record when
  each failure was first judged and when its outcome became available.
- Split by time: tune on earlier failures, check on later ones. Remove duplicates per run
  and per incident first.
- For unchosen candidates, use people: a sample where a reviewer marks each candidate
  appropriate or not, without seeing model scores. Reproduction jobs can run them for
  real, kept apart from production numbers.
- Score **every** eligible candidate with Jev, also where the rule's answer is obvious.
  Then any pair of thresholds can be replayed from stored scores with no new call.
- Measure cost and quality per failure, not per call. The cost is Jev calls (one per
  candidate) plus human time. Jev calls are cheap; the ambiguous band is what costs,
  because in `auto` every ambiguous failure goes to a person. The band is therefore
  tuned against how many reviews people can do, not only against accuracy.
- Agree beforehand, per error type: how many labelled cases, the allowed share of wrong
  and unsafe decisions, the cost cap, and what triggers a rollback to `shadow`.

## 8. First version

Built first, for Airflow and spark-operator only:

| Part | Content |
|---|---|
| Declared write targets | for a few chosen jobs: `job_output` with `write_mode` and `rerun_safe`, written by hand |
| Ledger fixes | identity (`job`, `job_run`, `attempt`, unit uid); `candidate`, `decision`, `outcome`; the `decision_id` carried into the submit; the write path of section 5 |
| Structured signals | `signals` with the fixed vocabulary, as of judgment time |
| One error type | `commit_conflict`: find earlier failures on the same declared target (the Q1 query), group them into a suspected `incident`, send one alert for the group |
| Shadow scoring | two candidates: the rule's `retry` and one allowed `retry_after`. Jev scores both; on a validation sample a person labels them too |
| Decisions | by the rules, exactly as today |

Built since, outside that first version ([airflow.md](airflow.md#a-task-that-is-not-a-spark-job)):
incidents keyed by the resource a failure points at (`incident.resource_key`, a file
path or `host:port`) instead of a declared write target, and a cap on as-is re-runs
counted across the runs of one job. The second is a rule in code, not a model's
judgment: N earlier runs of the job with the same error type and resource inside a
window turn `retry` into `escalate`, and the incident records the one failure that
alerts for it (`incident.escalated_failure_id`).

The structure part needs no history: declared targets plus live failures are enough for
the grouping. The scoring part needs outcomes, and those come only with failures. Until
enough exist, thresholds stay unset. Past failures cannot fill the gap: they have no
decision id and no declared targets.

### 8.1 The graph layer, as built

Built after the first version, as `infra/sql/14-ops-migrate-graph.sql`, `remediator/graph/`
and `remediator graph ...`. The ledger stays the source of truth: nothing is copied into a
second store.

**Storage.** Typed tables with foreign keys, as section 5 argued. What the ledger already
holds is a node or an edge as it is; the rest is six small tables; two views read all of
it in one shape.

| Node | Where it is | Edge | Where it is |
|---|---|---|---|
| Job, Run, Attempt | `job`, `job_run`, `attempt` | `has_run`, `has_attempt`, `failed_with` | foreign keys |
| Failure, Signal, Cause | `failures`, `signals`, `error_types` | `has_signal`, `classified_as` | foreign keys |
| Candidate, Judgment, Decision, Outcome | `candidate`, `judgment`, `decision`, `outcome` | `has_candidate`, `judged_by`, `decided`, `chose`, `executed_as`, `resulted_in` | foreign keys |
| Incident | `incident` | `member_of`, `about` | `incident_member`, `incident.dataset_id` |
| Dataset | `dataset` | `writes` | `job_output` (declared, `plan`, `iceberg`, `openlineage`, `asset`) |
| | | `reads` | `job_input` (new) |
| Infra | `infra` (new) | `registered_in`, `stored_in` | `dataset_infra` (new) |
| | | `occurred_on` | `attempt_infra` (new) |
| SchedulerTask | not a table: a task and its job are one | `depends_on` | `job_dependency` (new; `dag` or `asset`) |
| | | `propagated_from` | `failure_propagation` (new; a hypothesis with a confidence) |

`graph_node` and `graph_edge` are views over those tables: `(node_type, node_id, label,
props)` and `(src, rel, dst, props, observed_at)`. They serve the export and any walk over
a relation; the six questions join the tables directly. They are read-only: a relation
that needs a new table still gets one. Apache AGE is not used. Nothing here needs a path
of unknown length.

**When an edge is known.** An edge found from evidence has `valid_from` (when the fact was
true: the time of the attempt or the event) and `observed_at` (when it was recorded). A
judgment asks as of its own time and reads only edges observed by then, failures collected
by then, decisions made and outcomes observed by then. Asked again later with the same
time, a question gives the same answer. Only a person's declaration (`source = declared`)
says anything about re-run safety; a write found from a plan does not
(`ledger.rerun_safety`).

**Where the edges come from**, all written while a failure is judged and none of them
required:

| Edges | Source | Notes |
|---|---|---|
| `writes`, `reads` | the Spark plan: the collector now keeps the tables each SQL query reads and writes from the History Server's plan text (`graph/plan.py`) | the patterns follow the way Iceberg's scans and writes and Spark's file commands are printed; **not checked against a live History Server of every version**. A plan that does not match gives nothing, which is "not known" |
| `writes` | declared outputs (`config/job_outputs.yaml`, as before) | the only source that carries re-run safety |
| `writes` | Iceberg snapshot summaries: `remediator graph ingest-iceberg TABLE` | a snapshot names its writer by Spark application id; only a job with a stored failure can be matched |
| `reads`, `writes` | OpenLineage run events: `remediator graph ingest-openlineage FILE` | job matched by `<dag_id>.<task_id>` or by label; namespace to dataset kind is a small fixed mapping; events for jobs the ledger does not know are counted, not created |
| `depends_on`, `reads`, `writes` | the Airflow task: upstream task ids, and the URIs of the Assets in `inlets` and `outlets` (`RunIdentity.upstream`, `inlets`, `outlets`) | a job that produces an Asset another consumes becomes its upstream by that Asset; kept with a queued failure for the side judge |
| `registered_in`, `stored_in`, `occurred_on` | the Spark conf (`spark.sql.catalog.<name>.uri`, `fs.s3a.endpoint`, the warehouse) and the node of each pod (`spec.nodeName`) | names are `catalog@host:port`, `host:port`, the node; credentials, userinfo and query strings are cut |

**The six questions** (`graph/queries.py`; `remediator graph ask q1..q6 --failure ID`):

| # | Function | Used in judgment for |
|---|---|---|
| Q1 | `q1_same_table_conflicts` | context for Jev (how many other writers lost a commit just before); the grouping of `commit_conflict` reads the same edges, so a write found from a plan groups like a declared one |
| Q2 | `q2_upstream`: the upstream job by DAG dependency (same run id) or by a dataset this job reads and another writes (same data interval), and that run's state: `succeeded`, `failed`, `running`, `missing` | **caution**: for an error type that is about the input (`REMEDIATOR_UPSTREAM_ERRORS`, default `source_missing`), a failed upstream turns the re-run into `escalate`; a late or running upstream adds a note, leaves a rule's wait as it is and turns a plain immediate retry into a wait (below). Stores `propagated_from` |
| Q3 | `q3_shared_infra`: other jobs failing on the same catalog, object store or node inside a window | **grouping**: an error type that says that kind of resource is down (`graph/context.INFRA_ERRORS`) puts the failures of different jobs in one suspected incident keyed `infra:<kind>:<name>`, so an outage is one alert, and a plain immediate retry of a failure in it becomes a wait (below) |
| Q4 | `q4_track_record`: what followed each action for this error type on this job, on its neighbours (jobs sharing a dataset or resource in the graph) and anywhere | context for Jev |
| Q5 | `q5_incidents` | the incident id and alert of the decision (as before) |
| Q6 | `q6_similar`: earlier failures with the same set of signal keys, and what followed | context for Jev |

**Guardrails of 6.6 hold.** The graph can only add caution or context. The caution is of
two kinds: a Q2 escalation, and a wait. When a failure belongs to an infrastructure
incident (Q3), or its upstream run is late or still running (Q2), a rule's plain
`retry` becomes `retry_after` with `REMEDIATOR_GRAPH_WAIT_S` (300) plus up to
`REMEDIATOR_GRAPH_WAIT_JITTER_S` (60) seconds, fixed by the failure's identity so that the
jobs of an outage do not all return in the same second and a repeated judgment gives the
same number. It is the same re-run, later: the re-run gate (2.3) and the attempt and as-is
caps still apply, and a rule that already waits keeps its own delay. The first job of an
outage has no peer yet and is retried as the rule says. The graph adds no candidate,
turns no escalation into a re-run, and changes no rule. A step of it that fails is logged and left out; a judgment never
stops for it. `REMEDIATOR_GRAPH=off` turns all of it off.

**What Jev is told.** The state gets a `graph` part (`graph/context.facts`), only
categories and counts: how many other writers of the table lost a commit just before
(`none`, `1`, `2_to_3`, `more_than_3`, or `unknown` when no write target is known),
whether the upstream for the same interval is `failed`, `still running`, `no run yet`,
`succeeded` or `none known`, which kinds of shared resource are failing for other jobs,
whether an outage is widespread, how many earlier failures look alike and what the same
kind of change led to after them, and the same kind of change on neighbour jobs. A
question that could not be asked is `unknown`, never `none`. No name of a job, table, host
or node is sent (the second check, `jev.unsafe_strings`, still runs). A state with graph
facts is stored under its own prompt version, `v2-graph`, so it is never mixed with `v2`
scores; the version was not tuned on any evaluation set.

**The demo.** `remediator graph demo` replays a synthetic scenario through `core.judge`
in a scratch schema: three jobs and two older ones on one table, an upstream failure and
a reader that cannot find its input, a catalog outage over four jobs, an out-of-memory
failure fixed by a setting and a later one that looks like it. It answers Q1-Q6 and
exports the graph (`--out-dir`), and with `JEV_API_KEY` it shows live Jev scores next to
the rule's decision (`--compare` scores each state again without the graph part). It is
made to show what the graph does. It is not evidence that it helps: the scenario was
written with the answers in mind, and the Jev scores of one run say nothing about whether
the facts improve them.

Deferred:

- generic node/edge tables (the views of 8.1 are read-only) and Apache AGE;
- lineage that 8.1 does not read: column level, a plan pattern checked against a live
  History Server, Assets read on a live Airflow, upstream state for runs the remediator
  never saw, a `generation` for cleared runs, and a catalog or object store taken from
  anywhere but the Spark conf;
- model-judged causes (`unknown` failures) and model-judged incident membership;
- changes to a re-run that are not "more careful": `auto` can only pick among the
  candidates the rule lists and escalate; it cannot invent a setting;
- incident-aware candidates (different delays per writer);
- other schedulers, other job types, streaming.

## 9. Open questions for the owner

1. **Submission path.** spark-operator or `spark-submit` in production? The unit identity
   in 2.1 assumes a SparkApplication object.
2. **Job identity.** Is (scheduler instance, DAG, task) the right unit for overrides? For
   a mapped task, should a verified setting apply to all map indexes or only its own?
3. **Airflow try numbers.** Do they restart when a run is cleared? Decides whether
   `generation` is needed.
4. **Declaring outputs.** Who declares write targets and `rerun_safe`, and where (DAG
   argument, a file in the repo, a table)? Which jobs first?
5. **Re-run safety for rules.** Built for jobs declared `no` (2.3). An undeclared
   job is refused too by default (`REMEDIATOR_RERUN_UNKNOWN=escalate`), which escalates
   more; `allow` brings the old behaviour back.
6. **Allow-list.** Is the list in 6.1 acceptable to send to Jev? Are exception class
   names from the fixed vocabulary fine?
7. **Jev.** How it is called here, and its limits. A local model via Ollama could later
   fill the ambiguous band; it is excluded for now.
8. **Observation window and output check.** How long after a decision is "no result"
   final, and do any jobs have a check that their output is correct?
9. **Human labels.** Who reviews, how many cases per week are realistic, and where the
   label is entered.
10. **Criteria for opening a mode.** Sample size, allowed error and unsafe rates, cost
    cap, rollback trigger, per error type.
11. **Reviewing a model's adjustment.** Who approves promoting it to later runs?
12. **Alerts.** The alert goes to the log, and to Slack and a webhook when configured
    ([notify.md](notify.md)). Still open: who receives it, and what counts as the same
    group (the 10-minute window is a placeholder).
13. **Volume.** Roughly how many failures, and how many `commit_conflict`, per month?
    It bounds how soon any threshold can be set.
14. **Retention.** Periods for raw evidence, model context and the structured record.

## 10. Exception to fix

The catalog of what each open-source component says it can throw (`docs/evaluation.md`,
"Exception catalogs") is also in the graph, so that a failure can be asked what is known
about the name it carries.

    Failure -seen_as-> Exception -kind_of-> Cause (the error type)
    Exception -has_fix-> Fix -evidenced_by-> Evidence
    Exception -evidenced_by-> Evidence

- **Exception** (`exception_ref`): project, version, identifier (an error-condition name, an
  exception class, an S3 error code), SQLSTATE where the project gives one, the error
  type, the answer to "does a plain re-run help" (`as_is`, `with_change`, `no`,
  `depends`), the review that settled it, a provenance and a confidence.
- **Fix** (`exception_fix`): one candidate action: `adjust` (a setting and a direction),
  `retry`, `retry_after` (with its wait) or `escalate`; `retryable` (yes / no / depends);
  `rerun_safety`. A catalog entry never says a re-run is safe: it is `conditional` (only
  where the job's declared writes are idempotent, which the ledger knows), `unsafe` (the
  first run's outcome is unknown) or `n/a`. The fixes come from the rules of the error
  type, narrowed by the entry's own answer: `no` keeps escalate only.
- **Evidence** (`exception_evidence`): a URL, never text: the project's page for the
  exception, the page for the setting, a fixed JIRA issue, an accepted Stack Overflow
  answer, a closed GitHub issue. `supports_fix` is true only when the item's cause, read
  by the corpus rules, names the same kind of fix.
- **Provenance** of an exception and of a fix: `source-backed` (a linked source states
  the fix: the project's own message names the setting, or an accepted answer or a fixed
  issue does), `codex-reviewed` (a second reader agreed or settled the entry),
  `agent-judged`, `needs-evidence` (nobody could settle it; escalate),
  `learned-from-resolution` (a person fixed it; see "new errors" below).
- **Occurrence counts** (`exception_occurrence`): in how many items of each public
  source the name appears in the error text.

At judgment time the failure's own names (its exception and error-condition signals, the
class its error text names, the `[CONDITION]` in its text) are looked up in the projects
of the job type that produced it, and a `seen_as` edge is written. The edge changes
nothing the rules decide: it is context, like the other questions (6.6).

    remediator graph load-exceptions --projects $D/projects --corpus $D/corpus
    remediator graph ask fixes --failure 42
    remediator graph ask fixes --exception CommitFailedException --project pyiceberg
    remediator graph exception-coverage

`exception-coverage` counts, per project and version, the exceptions with at least one
fix, those with a concrete fix (adjust, retry, retry_after) and those whose only fix is a
human's, and how many have a source-backed one.

## 11. New errors and their resolutions

The catalog is a snapshot; production brings errors it does not know. Two things are kept
so that a person's fix is not lost:

- **The new-error inbox.** At judgment time, a failure that has an error text and no
  catalogued exception (its type may be `unknown` or a known one) becomes a *candidate*
  Exception (`exception_ref.status = 'candidate'`, project `new-errors`): a normalised
  template (the exception class and the first line of the message, numbers, ids, paths and
  host names replaced by `<*>`), first and last seen, a count, and up to five example
  failure ids. Candidates are not counted in `exception-coverage` and `ask fixes` does not
  list them. `remediator errors new [--since 3d]` shows them.
- **Resolutions.** `remediator resolve <failure_id> --action config_change|code_fix|data_fix|infra_fix|rerun_as_is|ignore
  [--key K --old A --new B] [--note T] [--link PR-or-ticket] [--by NAME]` records what a
  person did (`resolution`: the action with key, old and new value for a config change,
  a note, a link, who and when) and links it to the failure and its candidate Exception.
  Record the intervention before retrying. Migration 29 refreshes
  `next_run_succeeded` when the very next try of the same run, mapped task and
  generation ends. A later date, a skipped try or a retry submitted before the
  intervention earns no credit. A known failed output check counts as failure.
  Upgrading recomputes old flags and leaves uncertain cases unset.
- **Review.** Verify that the action was applied on the original input, then
  check the actual output. Run
  `remediator confirm-resolution ID --attempt ATTEMPT_ID --verified yes --by NAME`
  with the retry's ledger ID (`resolution.observed_attempt_id`). Use `no` for a
  checked failure. Leave an unknown result unreviewed. The reviewer attests to
  the input and output. Completion alone cannot establish either. A configuration
  change requires the previous value, an exact new value in the submitted overrides
  and no other changes. An unchanged retry requires identical recorded settings.
  Ambiguous interventions, ignored errors and contradictory reviews cannot
  establish a verified fix. Only a matching eligible candidate with pre-retry
  features can contribute a human example to classifier training.
- **Promotion.** `remediator errors promote [--exception N]` turns a candidate that has a
  resolution into a catalog entry: project `learned`, provenance `learned-from-resolution`,
  approval `pending`. Its one fix is the settings change a person made (an `adjust` of that
  key, retryable `depends`, re-run safety `unsafe`) or an `escalate`; `rerun_as_is` and
  `ignore` do not become a fix. Conflicting changes require review.
  Confidence reaches `medium` only for at least two matching verified resolutions.
  A person approves with `errors promote --approve N` or rejects with `--reject N`.
  A recurring template links to the same catalog entry. Only approved learned
  entries appear in `graph ask fixes`. Approval grants no retry permission.
- **Training export.** `remediator export training [--since 7d] [--out f.jsonl]` writes one
  line per resolution: the allow-listed error context (type, mode, class, text), the
  exception, its candidate fixes, the chosen fix, retry outcome and separate
  `verified` verdict. No job, run, pod or
  user name, no configuration, no raw log.
- **Redaction.** Everything stored for this purpose and everything exported passes through
  `remediator/redact.py`: credentials in URLs and connection strings, `password=`-style
  pairs, bearer and basic tokens, JWTs, cloud access keys and secrets, private-key blocks,
  authorization and cookie headers, e-mail and IP addresses, long tokens, and host names.
  It errs towards masking and cannot be a guarantee: the original text stays in
  `failures.error_text`, which is not exported.
