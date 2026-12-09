# Ontology and knowledge graph for failure judgment

Status: design draft. Nothing here is implemented. Statements about a production setup are
marked **(assumption)**; the only setup this repo knows is the local k3d stack.

## 1. Purpose and scope

Today each failed attempt is judged alone: collect its signals, classify them into one of
27 error types, follow the rule for that type. That is right when the cause sits inside
the job (a heap too small). It is wrong, or wasteful, when the cause sits outside it:

- Twenty jobs fail in the same minute because the catalog is down. Today that is twenty
  judgments, twenty retries and up to twenty escalations. It is one cause.
- Three jobs write the same Iceberg table and lose commits to each other. Each is told
  `retry`, all three re-run at once, and they conflict again.
- An upstream DAG is late. Every downstream job fails with `source_missing`, waits 600s,
  and spends its attempts before the upstream finishes.

The graph gives a judgment the two things a single failure does not carry: **what the job
shares with other jobs** (tables, catalog, object store, nodes, upstream tasks) and **what
happened before** (which action was taken for this cause, and whether it worked).

### Questions the graph must answer

| # | Question | Pattern in the graph |
|---|---|---|
| Q1 | Did other jobs writing the same table fail with a commit conflict around the same time? | Failure → Job —writes→ Dataset ←writes— Job ← Failure, in a time window |
| Q2 | Is this failure a consequence of an upstream run that is late or failed? | Failure → Job —reads→ Dataset ←writes— Job → latest Run; or Task —depends_on→ Task → Run |
| Q3 | Is a catalog, object store or node failing for everyone who uses it? | Failures in a window whose jobs or attempts reach the same Infra node |
| Q4 | Which action worked for this cause before: on this job, on similar jobs, overall? | Cause ← Failure —applied→ Action —resulted_in→ Outcome |
| Q5 | Is this failure already part of a known incident, so it should not be judged again? | Failure —part_of→ Incident (open) |
| Q6 | Which failures look like this one? | Failures sharing the same set of Signal keys |

### Out of scope

- Replacing the classifier or the rules. The graph adds context and candidates; the rule
  for the error type stays the default answer.
- Column-level lineage, data quality, cost optimisation.
- Detecting hangs (see the README roadmap). A hang becomes visible here only once the
  scheduler turns it into a failed attempt.

## 2. Classes (nodes)

Two layers. The **type level** is small and curated by hand: causes, actions, settings.
The **instance level** grows with every run: jobs, attempts, failures, judgments.

```mermaid
flowchart LR
  subgraph structure ["Structure - known before any failure"]
    T[SchedulerTask] -->|depends_on| T
    J[Job] -->|scheduled_as| T
    J -->|reads / writes| D[Dataset]
    D -->|registered_in / stored_in| I[Infra]
  end
  subgraph events ["Events - one failure"]
    J -->|has_run| R[Run] -->|has_attempt| A[Attempt]
    A -->|occurred_on| I
    A -->|failed_with| F[Failure]
    F -->|has_signal| S[Signal]
    F -->|propagated_from| F
    F -->|part_of| N[Incident]
    N -->|about| D
    N -->|about| I
    F -->|judged_by| G[Judgment]
    F -->|applied| X[Action]
    X -->|resulted_in| O[Outcome]
    O -->|observed_in| A
  end
  subgraph types ["Type level - curated"]
    F -->|classified_as| C[Cause]
    C -->|remediated_by| X
    X -->|adjusts| K[Setting]
    G -->|scores| X
  end
```

| Class | What one node is | Key properties |
|---|---|---|
| **Job** | a stable, named job | `job_name`, `job_type` (`spark`, …), `job_kind` (`batch` \| `streaming`), `rerun_safe` (unknown by default) |
| **Run** | one scheduled run of a job | `job_name`, `run_key` (Airflow: DAG run id), logical date |
| **Attempt** | one try within a run | `run_key`, `attempt`, unit name (Spark: SparkApplication name), `state`, `started_at`, `ended_at`, `duration_s`, `core_hours`, settings it ran with |
| **Failure** | a failed attempt as judged | `failure_id`, `failed_at`, `error_class`, `error_text`, config snapshot, raw evidence |
| **Signal** | one observed fact about a failure | `kind` (`exit_code`, `exception`, `error_condition`, `pod_status`, `log_flag`, `plan_op`, `stage_shape`), `key`, `value`, `source` (`cr` \| `pod` \| `log` \| `history`) |
| **Cause** | an error type | `error_code`, `failure_mode` (sub-type), `job_type`, `retryable`, `scope` (new, see below), `provenance` (`reproduced` \| `by_name`) |
| **Action** | something that can be done about a failure | `kind` (`adjust` \| `retry` \| `retry_after` \| `escalate`), and for `adjust` a Setting with from/to, for `retry_after` a `delay_s` |
| **Setting** | a knob | `target_path` (`executor.memory`, `conf.<key>`, `env.<key>`), `job_type`, `direction`, `steps` (the last one is the ceiling) |
| **Outcome** | what happened after an Action | `result` (`fixed` \| `same_cause` \| `other_cause` \| `no_attempt`), next attempt, duration and core-hours of that attempt |
| **Dataset** | a table or path a job reads or writes | `kind` (`iceberg_table` \| `path` \| `jdbc_table`), `identifier` (`catalog.namespace.table`), `location` |
| **Infra** | a shared resource | `kind` (`catalog` \| `object_store` \| `k8s_node` \| `k8s_namespace` \| `registry` \| `database`), `name`, `endpoint` |
| **SchedulerTask** | a task in a scheduler | `scheduler` (`airflow`), `dag_id`, `task_id` |
| **Judgment** | one judge's answer about one candidate | `judge` (`rule` \| `jev` \| `large_model` \| `human`), judge version, `question`, candidate, `score` 0..1, context sent, cost, latency |
| **Incident** | several failures with one shared cause | `cause`, the Dataset or Infra it is about, `opened_at`, `closed_at`, member count |

Notes on the choices:

- **`job_type` and `job_kind` stay on Job, Attempt and Cause**, as in the ledger today. A
  Flink or SQL-engine job adds its own Causes, Settings and Signal kinds; no class changes.
  A streaming job has one long Run whose Attempts are restarts; Signals such as lag would
  be a new `kind`. Nothing in this design handles streaming yet.
- **Signal has a stable `key`**, e.g. `exit_code=137`,
  `exception=org.apache.iceberg.exceptions.CommitFailedException`,
  `error_condition=PATH_NOT_FOUND`, `pod.waiting_reason=ImagePullBackOff`. The sorted set
  of keys is a failure's *signature*; two failures with the same signature are "similar"
  (Q6). The free-text `evidence` lines stored today cannot be compared this way.
- **Action is both a template and an instance.** A rule row is a template ("for `heap`,
  raise `executor.memory` one step"). The instance is what was done to one failure
  (`executor.memory` 640m → 1g).
- **Incident is an addition** to the classes asked for. `propagated_from` alone needs a
  root failure, and Q1 and Q3 have none: the conflicting writers, or the jobs hit by an
  outage, are peers. An Incident is the node they all attach to.
- **Cause gets a `scope`**: which kind of node the cause is about. It tells the graph
  where to look for other affected jobs. Proposed values for the 27 types:

  | `scope` | Error types | Look for neighbours through |
  |---|---|---|
  | `job` | `heap`, `jvm_overhead`, `python_mem`, `driver`, `skew_partition`, `jdbc_partition`, `serializer_buffer`, `broadcast_timeout`, `shuffle_fetch`, `executor_lost`, `s3_throttle`, `disk_space` | nothing; history of the same job |
  | `dataset` | `commit_conflict`, `commit_state_unknown`, `source_missing`, `data_format` | reads / writes |
  | `infra` | `catalog_unavailable`, `s3_slowdown`, `auth_expired`, `network_transient`, `pod_evicted`, `pod_unschedulable`, `quota_exceeded`, `image_pull` | registered_in / stored_in / occurred_on |
  | `code` | `dependency_missing`, `non_resource` | nothing; needs a human |
  | none | `unknown` | signature only |

## 3. Relations (edges)

Cardinality is source : target.

| Edge | From → To | Card. | Meaning / properties |
|---|---|---|---|
| `scheduled_as` | Job → SchedulerTask | N:1 | usually 1:1 **(assumption)** |
| `depends_on` | SchedulerTask → SchedulerTask | N:M | DAG upstream; `source` (`dag` \| `asset` \| `derived`) |
| `reads` | Job → Dataset | N:M | `first_seen`, `last_seen`, `source` |
| `writes` | Job → Dataset | N:M | same |
| `registered_in` | Dataset → Infra (catalog) | N:1 | |
| `stored_in` | Dataset → Infra (object store) | N:1 | |
| `has_run` | Job → Run | 1:N | |
| `has_attempt` | Run → Attempt | 1:N | |
| `occurred_on` | Attempt → Infra | N:M | one edge per pod: `role` (driver \| executor), `pod_name`, node |
| `failed_with` | Attempt → Failure | 1:0..1 | |
| `has_signal` | Failure → Signal | 1:N | |
| `classified_as` | Failure → Cause | N:1 | `failure_mode`, classifier version |
| `remediated_by` | Cause → Action (template) | 1:N | the rule: `priority`, `condition`, `max_retries` |
| `adjusts` | Action → Setting | N:0..1 | only for `adjust` |
| `judged_by` | Failure → Judgment | 1:N | one per (candidate, judge) |
| `scores` | Judgment → Action | N:1 | the candidate that was scored |
| `applied` | Failure → Action (instance) | 1:0..1 | the final decision; `decided_by`, policy version |
| `resulted_in` | Action (instance) → Outcome | 1:0..1 | |
| `observed_in` | Outcome → Attempt | N:0..1 | the next attempt; none after `escalate` |
| `propagated_from` | Failure → Failure \| Run | N:0..1 | the upstream failure or late run this one follows from; `confidence`, `method` (`rule` \| `jev` \| `human`) |
| `part_of` | Failure → Incident | N:0..1 | |
| `about` | Incident → Dataset \| Infra | N:1 | the shared resource |

Derived, not stored: a job that reads a table another job writes depends on it
(`reads` + `writes` ⇒ a `depends_on` with `source = derived`). This catches cross-DAG
dependencies that the DAG structure does not show.

Every instance-level edge carries a time (`observed_at`, or `first_seen` / `last_seen`).
Q1–Q3 are all "within a window" questions, so time matters more than path length.

### Example: three writers of one table (Q1)

```mermaid
flowchart LR
  JA[Job orders_hourly] -->|writes| D[("Dataset sales.orders")]
  JB[Job orders_backfill] -->|writes| D
  JC[Job orders_compact] -->|writes| D
  FA["Failure 03:01"] --> JA
  FB["Failure 03:01"] --> JB
  FC["Failure 03:02"] --> JC
  FA -->|classified_as| C[Cause commit_conflict]
  FB -->|classified_as| C
  FC -->|classified_as| C
  FA -->|part_of| N["Incident - commit_conflict on sales.orders"]
  FB -->|part_of| N
  FC -->|part_of| N
  N -->|about| D
```

Judged alone, all three get `retry` and collide again. With the Incident visible, the
candidates differ per job: one `retry`, the others `retry_after` with different delays.
All of them are still existing action kinds.

## 4. Mapping from what exists today

| Node / edge | In the ledger today | New |
|---|---|---|
| Job | `job_name` text in `failures`, `runs`, `job_overrides`; `job_type`, `job_kind` columns | a `job` node; `rerun_safe` |
| Run, `has_run` | `(job_name, run_key)` on `failures` and `runs` | nothing; a view is enough |
| Attempt, `has_attempt` | `runs`: one row per attempt despite the name (`run_id` = unit name, `run_key`, `attempt`, `state`, `duration_s`, `core_hours`, `applied_overrides`, `submitted_by`) | `started_at`, `ended_at` as columns (today only inside `failures.raw`) |
| Failure, `failed_with` | `failures` (joined to `runs` by `app_name`) | nothing |
| Signal, `has_signal` | `failures.evidence[]` (free text), `error_class`, `error_text`, `raw`; `failure_executors`; `failure_stages` | a `signals` table with stable keys, filled from `raw` |
| Cause, `classified_as` | `error_types`; `failures.error_code`, `failure_mode` | `scope`, `provenance`; classifier version on the edge |
| Action template, `remediated_by` | `remediation_rules` (`action`, `delay_s`, `max_retries`, `priority`, `condition`) | nothing |
| Setting, `adjusts` | `remediation_rules.target_path`, `direction`, `steps`, `step_default` | nothing to start; a `setting` node only if two rules must share one ladder |
| Action instance, `applied` | `failures.decision`, `decision_reason`, `suggest_path/from/to`, `delay_s`; `job_overrides` | `decided_by`, policy version |
| Outcome, `resulted_in`, `observed_in` | `runs.parent_failure_id` → that run's `state`; `job_overrides.succeeded_at` | a view (`action_outcomes`); human resolution of an escalation |
| Judgment, `judged_by`, `scores` | only the rule's: `failures.rule_id`, `action` (what the rule said) vs `decision` (what was done). No score. | `judgments` table |
| SchedulerTask, `scheduled_as` | `runs.submitted_by` (`airflow`); `run_key` is the Airflow run id. `dag_id` and `task_id` are not stored. | node + edge |
| `depends_on` | nothing | edge |
| Dataset, `reads`, `writes` | nothing. Hints only: plan operator names in `raw.history.sql_ops`, catalog settings in `failures.config.conf` | node + edges |
| Infra, `occurred_on`, `registered_in`, `stored_in` | nothing. `failure_executors.pod_name` is stored, the node is not; `capacity.py` reads nodes live and stores nothing | node + edges |
| Incident, `part_of`, `about`, `propagated_from` | nothing | node + edges |

One thing to change in existing behaviour: `make reclassify` overwrites
`failures.error_code`. With stored judgments depending on the classification, the
classifier version has to be recorded, or old judgments silently refer to a cause the
failure no longer has.

### Sources for the new data

| Data | Source | Cost and caveats |
|---|---|---|
| `dag_id`, `task_id`, upstream tasks | The Airflow adapter already runs inside the task and has its context (`ti.dag_id`, `ti.task_id`, the task's upstream ids). Record them in `record_attempt`. | Cheap. Covers one DAG. Cross-DAG links (assets, sensors, triggers) need the Airflow API or the derived `reads`/`writes` rule above. |
| Tables read / written | (a) The Spark plan the collector already fetches from the History Server: scan and write operators name the table. (b) An OpenLineage listener on the job, which reports inputs and outputs as data. (c) Declared in the DAG (Airflow assets / outlets). (d) The Iceberg catalog: snapshot summaries record the writing application. | (a) needs no job change but parses operator text, and a job that fails before planning has no plan. (b) is the clean source but changes every job's configuration. (d) only sees commits that succeeded, so a job that has never succeeded is invisible; the exact summary fields are **to be verified**. Start with (a) from *successful* runs too, since the edge is a property of the job, not of the failure. |
| Catalog and object store of a job | `failures.config.conf`: `spark.sql.catalog.<name>.*` and the S3A endpoint, when the job sets them in its spec **(assumption: they are visible there and not injected some other way)** | Cheap. One node per distinct endpoint. Polaris, SeaweedFS or S3 are examples; which ones production uses is not known here. |
| Node of each pod | `spec.nodeName` from the `kubectl get pods` call the collector already makes; node labels (zone, instance type) from `kubectl get nodes`, which `capacity.py` already calls | Cheap. Pods are gone after some time, so it must be captured at collection. If production uses plain `spark-submit` instead of spark-operator **(unknown)**, pod selection by the operator's label does not work and needs another selector. |

## 5. Storage

**Start in the existing Postgres `ops` database, with plain tables.** Not Apache AGE, not
a graph database.

Reasons:

- Most of the graph is already there as tables with foreign keys (section 4). Moving it
  would mean keeping two stores in step.
- `judge()` writes the failure, the decision and the override in one place. Judgments and
  outcomes belong in the same transaction scope.
- The questions are fixed patterns of two or three hops with a time window (section 1).
  Those are joins. Nothing needs variable-length paths yet; the one recursive case
  (upstream of upstream) is a recursive CTE over a DAG that is small.
- The volume is small: nodes grow with jobs and tables, edges with failures.
- One system fewer to run, back up and secure.

Apache AGE (openCypher inside Postgres) is the middle step if Cypher becomes worth it. It
is an extension, so it must be installable on the production Postgres and support its
version; both are **unknown** (the local cluster runs PostgreSQL 18).

Move to a graph database when at least one of these is true:

- queries regularly need paths longer than three hops or of unknown length
  (root-cause search across many DAGs);
- graph algorithms are wanted (community detection to find incidents, centrality to rank
  root causes);
- a recursive query takes longer than the time a judgment may take;
- other teams want to query the graph themselves and ask for Cypher.

Because the generic tables below are just (node, edge) rows, exporting them later is a
bulk copy, not a redesign.

### Shape

- Classes that already have a table keep it (`failures`, `runs`, `error_types`,
  `remediation_rules`). Their foreign keys are the edges.
- Classes that are new and change slowly go into one generic node table (`kg_node`).
- Relations that are new go into one generic edge table (`kg_edge`).
- `signals` and `judgments` get their own tables: they are large, typed, and queried by
  their own columns.
- Outcome and confidence are views over what is stored. Nothing is counted twice.

### Draft DDL (sketch, not a migration)

```sql
-- Type level: annotate what exists.
ALTER TABLE error_types
  ADD COLUMN scope      text CHECK (scope IN ('job','dataset','infra','code')),
  ADD COLUMN provenance text CHECK (provenance IN ('reproduced','by_name'));

-- New, slowly changing nodes: job, dataset, infra, scheduler_task, incident.
-- key is the natural id: job_name, 'catalog.ns.table', 'k8s_node:<name>', 'airflow:<dag>.<task>'.
CREATE TABLE kg_node (
  kind       text NOT NULL,
  key        text NOT NULL,
  props      jsonb NOT NULL DEFAULT '{}',
  first_seen timestamptz NOT NULL DEFAULT now(),
  last_seen  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kind, key)
);

-- New edges. A node kept in its own table is addressed by (kind, key) too:
-- ('failure', failure_id::text), ('attempt', run_id).
CREATE TABLE kg_edge (
  edge_id     bigserial PRIMARY KEY,
  src_kind    text NOT NULL,
  src_key     text NOT NULL,
  rel         text NOT NULL,   -- reads | writes | depends_on | scheduled_as | registered_in
                               -- | stored_in | occurred_on | propagated_from | part_of | about
  dst_kind    text NOT NULL,
  dst_key     text NOT NULL,
  props       jsonb NOT NULL DEFAULT '{}',
  source      text NOT NULL,   -- dag | plan | openlineage | declared | pod | rule | jev | human
  confidence  real CHECK (confidence BETWEEN 0 AND 1),
  first_seen  timestamptz NOT NULL DEFAULT now(),
  last_seen   timestamptz NOT NULL DEFAULT now(),
  UNIQUE (src_kind, src_key, rel, dst_kind, dst_key)
);
CREATE INDEX kg_edge_dst_idx ON kg_edge (dst_kind, dst_key, rel);

-- One observed fact per row. key is what makes two failures comparable.
CREATE TABLE signals (
  failure_id bigint NOT NULL REFERENCES failures(failure_id) ON DELETE CASCADE,
  kind       text   NOT NULL,   -- exit_code | exception | error_condition | pod_status
                                -- | log_flag | plan_op | stage_shape
  key        text   NOT NULL,   -- 'exit_code=137', 'exception=...CommitFailedException'
  value      text,
  source     text   NOT NULL,   -- cr | pod | log | history
  PRIMARY KEY (failure_id, key)
);
CREATE INDEX signals_key_idx ON signals (key);

-- Every answer of every judge about every candidate. Never updated.
CREATE TABLE judgments (
  judgment_id    bigserial PRIMARY KEY,
  failure_id     bigint NOT NULL REFERENCES failures(failure_id),
  question       text   NOT NULL CHECK (question IN ('action','cause','same_incident')),
  candidate      jsonb  NOT NULL,  -- {"action":"adjust","target_path":"executor.memory","to":"1g"}
  candidate_key  text   NOT NULL,  -- canonical form of candidate, for grouping
  candidate_from text[] NOT NULL,  -- rule | same_job | similar_job | incident
  judge          text   NOT NULL CHECK (judge IN ('rule','jev','large_model','human')),
  judge_version  text,             -- rule_id, model id, or who
  score          real CHECK (score BETWEEN 0 AND 1),  -- NULL for a rule
  answer         text,             -- raw answer of a yes/no judge
  prompt_version text,
  context        jsonb,            -- exactly what the judge was shown
  classifier_ver text,
  mode           text NOT NULL CHECK (mode IN ('shadow','suggest','auto')),
  cost_usd       numeric(12,8),
  latency_ms     int,
  created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX judgments_failure_idx ON judgments (failure_id, question);

-- Thresholds live apart from the answers, so they can change without new calls.
CREATE TABLE cascade_policy (
  policy_id  serial PRIMARY KEY,
  question   text NOT NULL,
  scope      text,                 -- optional: a policy per cause scope
  t_accept   real NOT NULL,        -- Jev score at or above: accept the candidate
  t_reject   real NOT NULL,        -- Jev score at or below: reject it
  active     boolean NOT NULL DEFAULT false,
  tuned_on   text,                 -- which stored judgments it was tuned on
  created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE failures
  ADD COLUMN decided_by text,      -- rule | jev | large_model | human
  ADD COLUMN policy_id  int REFERENCES cascade_policy(policy_id);

-- Outcome of the action applied to a failure: the attempt that answered it.
CREATE VIEW action_outcomes AS
SELECT f.failure_id, f.job_name, f.run_key, f.error_code, f.failure_mode,
       f.decision AS action, f.suggest_path, f.suggest_to, f.delay_s,
       r.run_id AS next_attempt, nf.error_code AS next_error_code,
       CASE WHEN f.decision = 'escalate' OR r.run_id IS NULL THEN 'no_attempt'
            WHEN r.state = 'COMPLETED'                       THEN 'fixed'
            WHEN nf.error_code = f.error_code                THEN 'same_cause'
            WHEN nf.failure_id IS NOT NULL                   THEN 'other_cause'
       END AS result
FROM failures f
LEFT JOIN runs r      ON r.parent_failure_id = f.failure_id
LEFT JOIN failures nf ON nf.app_name = r.app_name
WHERE f.decision IS NOT NULL;
```

Q1 in this schema, to show that joins are enough:

```sql
-- Failures, within 10 minutes of failure $1, of other jobs that write a table its job writes.
SELECT o.failure_id, o.job_name, o.error_code, w1.dst_key AS dataset
FROM failures f
JOIN kg_edge w1 ON w1.rel = 'writes' AND w1.src_kind = 'job' AND w1.src_key = f.job_name
JOIN kg_edge w2 ON w2.rel = 'writes' AND w2.dst_kind = w1.dst_kind
               AND w2.dst_key = w1.dst_key AND w2.src_key <> f.job_name
JOIN failures o ON o.job_name = w2.src_key
               AND o.failed_at BETWEEN f.failed_at - interval '10 minutes'
                                   AND f.failed_at + interval '10 minutes'
WHERE f.failure_id = $1;
```

The price of the generic tables: no foreign keys on `kg_edge`, so a wrong key is not
caught by the database. If one relation becomes central (likely `reads`/`writes`), give
it its own typed table.

## 6. How Jev uses the graph

What is known about Jev comes from the owner's benchmark
([jev-rag-cost-benchmark](https://github.com/DE-Dobby/jev-rag-cost-benchmark)): it answers
a yes/no question with a probability, costs far less per call than a large model and
answers in about 0.2s. There it was overconfident in the middle of its range, and it
reads the question wording literally. The pattern that worked was: ask Jev first, send
only the ambiguous cases to another model, and store every answer so thresholds can be
re-tuned without new calls. That benchmark was hallucination detection on English text.
That the pattern carries over to failure judgment is **an assumption this design has to
test**, which is why it starts in shadow mode.

Consequence for the design: **Jev never writes an action. It scores candidates that
something else produced.** The graph's job is to produce good candidates and a small,
relevant context.

```mermaid
flowchart TD
  F[failed attempt] --> CL["collect + classify<br/>unchanged"]
  CL --> CG["candidates<br/>rule + graph neighbours"]
  CG --> GR["guardrail filter<br/>allowed actions, settings, steps"]
  GR --> JV["Jev - one score per candidate"]
  JV -->|"score ≥ t_accept"| ACC[accepted]
  JV -->|"score ≤ t_reject"| REJ[rejected]
  JV -->|in between| LM["larger model - yes / no"]
  LM --> ACC
  LM --> REJ
  LM -->|unsure| HU["human - escalate<br/>with the suggestion attached"]
  ACC --> PICK[pick the best accepted candidate]
  REJ -->|nothing accepted| HU
  PICK --> STOP["stop conditions<br/>unchanged"]
  STOP -->|stop| HU
  STOP -->|go| ACT["adjust / retry / retry_after"]
  ACT --> OUT[outcome of the next attempt]
  OUT --> ST[("judgments + outcomes")]
  HU --> ST
  JV --> ST
  LM --> ST
  ST -.->|history, confidence| CG
  ST -.->|re-tune thresholds offline| JV
```

### 6.1 Candidate generation

Candidates come from a closed set and are few (five at most):

1. **The rule's answer**: what `rules.choose()` returns today. Always a candidate.
2. **Other rules of the same cause** whose condition holds (a lower-priority lever).
3. **Same job, same cause**: the action whose Outcome was `fixed` last time.
4. **Similar jobs**: the action with the best confidence (section 7) for this cause among
   failures with the same signature, or of jobs sharing a Dataset.
5. **Incident-aware**, when the failure is `part_of` an open Incident or a graph query
   (Q1–Q3) finds one: `retry_after` with a delay from the allowed list, or `escalate`
   because the incident is already escalated once.

`escalate` needs no score. It is what happens when no candidate is accepted.

### 6.2 Context passed to Jev

A short text built from a subgraph of at most two hops around the failure, in a fixed
order and under a fixed size. It is stored with the judgment (`judgments.context`).
The example is illustrative; its names and numbers are made up.

```text
FAILURE   job=orders_hourly type=spark kind=batch attempt=1 of 3
CAUSE     commit_conflict / commit_failed   (classifier: by name, not reproduced)
SIGNALS   exception=org.apache.iceberg.exceptions.CommitFailedException
          driver exit_code=1; no OOM signal
THIS RUN  no earlier attempt
THIS JOB  commit_conflict 4 times in 30 days: retry -> fixed 3, same_cause 1
NEIGHBOURS  writes sales.orders; 2 other writers of sales.orders failed with
          commit_conflict within 2 minutes (orders_backfill, orders_compact)
UPSTREAM  all upstream tasks succeeded
OVERALL   commit_conflict + retry: fixed 31 of 40 runs
CANDIDATE retry_after 120s
```

Rules for the context: only facts from the ledger and the graph; counts, not long lists;
log text cut short and marked as quoted material; the same template for every call of one
`prompt_version`, because Jev is sensitive to wording.

### 6.3 Question and output

One call per candidate, each independent, so the scores do not have to add up to 1.

> Given the failure above, will the next attempt of this job succeed if this action is
> taken: `<candidate>`? Answer with the probability that it succeeds.

Output per failure, stored as one `judgments` row each:

```json
{"retry": 0.41, "retry_after 120s": 0.83, "retry_after 600s": 0.78}
```

Two more questions use the same form and the same table (`judgments.question`):

- `cause`, only when the classifier returns `unknown`: "Is this failure a case of
  `<error_code>`?" for the few causes whose signals partly match.
- `same_incident`, only when the graph query is not decisive: "Does this failure have the
  same cause as incident `<summary>`?" A clear match (same cause, same Dataset or Infra,
  inside the window) is linked by rule without asking.

### 6.4 Cascade thresholds

Per candidate, with the active `cascade_policy`:

| Jev score | What happens |
|---|---|
| ≥ `t_accept` | accepted by Jev alone |
| ≤ `t_reject` | rejected by Jev alone |
| in between | the larger model is asked the same question, yes / no |

Then, per failure:

- **auto**: at least one candidate is accepted → take the highest-scored one; on a tie the
  rule's candidate wins. Stop conditions then run on it.
- **larger model**: only for candidates in the ambiguous band.
- **human**: nothing accepted, the larger model is unsure, or the accepted candidate
  differs from the rule for a cause not yet opened for automatic decisions → `escalate`,
  with the scores and the best candidate attached as a suggestion.

The thresholds have no starting value worth writing down. They are chosen from stored
judgments with known outcomes, not from reading the score as a real probability. Until
there is enough data they stay unset and the mode stays `shadow`. In the benchmark, a
mid-priced fallback model did as well as an expensive one, so "larger" should be tried
with a mid-tier model first.

### 6.5 Storing every judgment

Every score from every judge is a row in `judgments`, including the rule's own answer
and, later, the human's. The decision is a function of (stored scores, policy), so a new
threshold, a different fallback model or a per-scope policy is evaluated by replaying
stored rows. No new calls are needed unless the prompt or the context changes; that is
what `prompt_version` is for.

### 6.6 Guardrails

- **Closed set.** A candidate is one of the four action kinds. For `adjust`: a setting
  registered in `remediation_rules` for that job type, moved one step on its ladder. For
  `retry_after`: a delay from a fixed list. Jev's output is read only as a number for a
  candidate id; no text from a model is ever turned into an action or a value.
- **Stop conditions always apply, after the pick**: attempts used up, as-is retry cap,
  ceiling reached, same suggestion again, value does not fit on a node. A model cannot
  add attempts.
- **Some rules are not Jev's to override.** A cause with `retryable = false`, or one
  whose rule escalates because a re-run is unsafe (`commit_state_unknown`), produces no
  re-run candidate at all.
- **Suggest-only first.** Stages, each entered only on evidence from the one before:
  1. `shadow`: rules decide as today; Jev scores are stored and compared with outcomes.
  2. `suggest`: escalations carry Jev's suggestion for the human; decisions unchanged.
  3. `auto`, narrow: Jev may only make a decision *more careful* (turn `retry` into
     `retry_after`, or stop early when an incident is open).
  4. `auto`, per cause: Jev may pick among candidates for causes where replay shows it
     does better than the rule.
- **Fail to today's behaviour.** Jev unreachable, slow or returning nonsense → the rule's
  answer, as if Jev did not exist.
- **Log text is untrusted input.** It is cut short and quoted. Since the only output is a
  score for a fixed candidate, the worst a hostile log line can do is skew one score.
- **Budget.** A cap on candidates per failure and on calls per incident: an outage
  touching 200 jobs is one judgment, not 200.

Where it plugs in: `core._suggest()` is already the single place a second source is meant
to be consulted, and `stop_reason()` runs after it whatever the source.

## 7. Write-back loop

1. A decision is applied (`failures.decision`).
2. The next attempt ends. `runs.parent_failure_id` links it to the failure it answers;
   `action_outcomes` derives the result: `fixed`, `same_cause`, `other_cause`,
   `no_attempt`.
3. A human who resolves an escalation records what the cause was and what they did, as a
   `judgments` row with `judge = 'human'`. Without this, escalated failures never get a
   label, and they are the cases most worth learning from.
4. The result is evidence for later failures: it appears in the context ("THIS JOB",
   "OVERALL"), it ranks candidates, and it is the label for tuning thresholds.
5. When an Incident closes, its failures count once (below).

### Confidence per (cause, action)

A smoothed success rate, not a raw one:

```text
confidence(cause, action) = (fixed + a) / (n + a + b)
```

- `n` counts **runs**, not attempts, and an Incident counts as **one** observation.
  Otherwise one catalog outage with 50 retried jobs would look like 50 proofs.
- `a`, `b` are the prior. It comes from the rule's provenance: a rule checked against a
  reproduction job starts higher and firmer than one taken from documentation only.
- Three levels: (job, cause, action), (cause, failure_mode, action), (cause, action). Use
  the narrowest level that has enough observations; otherwise fall back to the wider one.
- Older outcomes weigh less (a half-life), because clusters and data change.
- For gating a decision use a lower bound of the estimate, not its mean; with few
  observations the two are far apart, which is the point.
- For `adjust`, `same_cause` after a step that was not the last is "not enough yet", not
  "wrong": the lever moves one step at a time by design. The observation is the run:
  did it end `fixed`, and at which value.

Two limits to state plainly:

- **Only the applied action gets an outcome.** What the other candidates would have done
  is never observed. Scores of unapplied candidates can be labelled only by a human or by
  replaying a reproduction job.
- **A fixed re-run does not prove the action caused it.** A `retry_after` that succeeds
  may have succeeded without the wait. The confidence says "this was followed by success
  this often", no more.

## 8. Cold start

The graph is empty until failures are imported, but its three parts fill at different
times:

| Part | Available | Needs |
|---|---|---|
| Type level: 27 causes, 30 rules, their settings | now | `scope` and `provenance` filled in by hand (27 rows) |
| Structure: jobs, tasks, `depends_on`, `reads`/`writes`, catalog, store | before any failure | one pass over the DAGs and over successful runs |
| Events: failures, signals, judgments, outcomes | only as failures happen | time, or a backfill |

**Minimum useful data.** Q1–Q3 need no history at all, only structure plus live failures:

- per job: the tables it writes, the tables it reads, its upstream tasks, its catalog and
  object store;
- per failure: time, job, cause (already stored).

With that, correlation by rule works on day one, with no model involved. This is also the
cheapest part to check by hand.

Q4 and everything Jev-related need outcomes. Until then:

- confidence is the prior, so candidates rank exactly as the rules do today;
- Jev runs in `shadow`, and its scores wait for labels;
- thresholds cannot be tuned. How long that takes is counted in failures with a known
  outcome, not in days. The benchmark used 1,000 cases to pick thresholds; this ledger
  will have far fewer for a long time, so thresholds will be coarse and per-cause policies
  are not realistic early on.

Ways to shorten it:

- **Backfill** from `failures.raw`: signals can be re-derived from stored evidence, the
  way `make reclassify` already replays the classifier. Locally that is only the
  reproduction jobs.
- **Import past production failures**, if task logs and run history are kept
  **(unknown)**. Old pods are gone, so such rows have log signals only and no pod or node
  signals.
- **Reproduction scenarios** in `faults/` for the shared-cause cases: two jobs writing
  one table, an upstream that lands late. These give labelled examples of exactly the
  cases the graph exists for, and none of them is reproduced today.

## 9. Open questions for the owner

1. **Submission path.** Is production Spark run through spark-operator or `spark-submit`?
   It decides how an attempt is identified and where pod and node signals come from.
2. **Jobs and tasks.** Is one job always one Airflow task? How are cross-DAG dependencies
   expressed (assets, sensors, triggers, or only schedule times)?
3. **Lineage source.** Is adding an OpenLineage listener to the jobs acceptable, or should
   `reads`/`writes` come from the Spark plan and from declarations in the DAG?
4. **Catalog and storage.** Which catalog and object store, how many of each, and are
   their endpoints visible in the job's Spark configuration?
5. **Volume and history.** Roughly how many failures per month, and are past logs kept
   long enough to backfill? This decides whether thresholds can be tuned at all.
6. **Jev in this setting.** How it is called, its context limit and latency here, and
   which model is the "larger" one. Should the question be asked in English only?
7. **Human feedback.** Where do escalations go, and how can the resolution come back as a
   label (a CLI command, a ticket field, a chat reply)?
8. **What may be automatic.** Which causes may ever be decided by Jev instead of the
   rule? Is stage 3 ("only more careful") acceptable as the first automatic step?
9. **Re-run safety.** Who declares that a job is safe to re-run after a partial write
   (`rerun_safe`)? Unknown is treated as today: the rule decides.
10. **Data leaving the cluster.** Error text can contain data values (a failed cast shows
    the value). May log excerpts be sent to Jev and to a larger model?
11. **Postgres extensions.** Is Apache AGE installable on the production Postgres, should
    it ever be wanted?
12. **Incident as a class.** It is not in the original class list. Keep it, or model
    shared causes with `propagated_from` only?
13. **Reclassification.** Keep the history of classifications (with classifier version)
    instead of overwriting, so stored judgments stay interpretable?
14. **Retention.** How long to keep `judgments.context` and `failures.raw`?
