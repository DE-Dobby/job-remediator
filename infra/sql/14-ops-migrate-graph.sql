-- The knowledge graph (docs/ontology.md, sections 2, 3 and 5). Run after
-- 13-ops-migrate-model.sql; safe to run again. No row and no column of an existing
-- table is changed.
--
-- The ledger stays the source of truth. A node is a row of a table that already exists
-- (job, job_run, attempt, failures, signals, dataset, decision, outcome, incident,
-- candidate, judgment) or of one of the few new ones below (infra). An edge is either a
-- foreign key that already exists or a row of one of the new edge tables. The two views
-- at the end, graph_node and graph_edge, read all of them as one generic shape, for
-- export and for a walk over any relation. The typed questions (graph/queries.py) join
-- the tables directly and do not go through the views.
--
-- Every edge written from evidence carries observed_at, the time it was recorded: a
-- judgment reads only edges observed at or before its own time, so nothing that was
-- learned later leaks into it.

-- ---------------------------------------------------------------- new nodes

-- A shared resource a job depends on: the catalog, the object store, a node.
CREATE TABLE IF NOT EXISTS infra (
  infra_id bigserial PRIMARY KEY,
  kind     text NOT NULL CHECK (kind IN ('catalog', 'object_store', 'k8s_node',
                                         'k8s_namespace', 'registry')),
  name     text NOT NULL,                -- no credentials, no query string
  UNIQUE (kind, name)
);

-- ---------------------------------------------------------------- new edges

-- Dataset -> Infra: registered_in (a table in a catalog) and stored_in (its files in an
-- object store).
CREATE TABLE IF NOT EXISTS dataset_infra (
  dataset_id  bigint NOT NULL REFERENCES dataset,
  infra_id    bigint NOT NULL REFERENCES infra,
  relation    text   NOT NULL CHECK (relation IN ('registered_in', 'stored_in')),
  source      text   NOT NULL,           -- conf | declared | openlineage
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (dataset_id, infra_id, relation)
);
CREATE INDEX IF NOT EXISTS dataset_infra_infra_idx ON dataset_infra (infra_id);

-- Job -> Dataset: reads. The `writes` edge is job_output, which already exists; rows
-- found from evidence (source plan, iceberg, openlineage, asset) sit next to the
-- declared ones. Only declared rows say anything about re-run safety.
CREATE TABLE IF NOT EXISTS job_input (
  job_id      bigint NOT NULL REFERENCES job,
  dataset_id  bigint NOT NULL REFERENCES dataset,
  source      text   NOT NULL,           -- declared | plan | openlineage | asset
  valid_from  timestamptz NOT NULL,
  valid_to    timestamptz,               -- NULL = still valid
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (job_id, dataset_id, source, valid_from)
);
CREATE INDEX IF NOT EXISTS job_input_dataset_idx ON job_input (dataset_id);

-- Observation time of the writes edges found from evidence (job_output has none: a
-- declared row's valid_from is when a person declared it).
ALTER TABLE job_output ADD COLUMN IF NOT EXISTS observed_at timestamptz;

-- Job -> Job: depends_on, from the scheduler (DAG task dependencies, Assets). A task and
-- its job are one thing here, so SchedulerTask is not a separate table.
CREATE TABLE IF NOT EXISTS job_dependency (
  job_id          bigint NOT NULL REFERENCES job,
  upstream_job_id bigint NOT NULL REFERENCES job,
  source          text   NOT NULL CHECK (source IN ('dag', 'asset')),
  valid_from      timestamptz NOT NULL,
  valid_to        timestamptz,
  observed_at     timestamptz NOT NULL,
  PRIMARY KEY (job_id, upstream_job_id, source),
  CHECK (job_id <> upstream_job_id)
);
CREATE INDEX IF NOT EXISTS job_dependency_up_idx ON job_dependency (upstream_job_id);

-- Attempt -> Infra: occurred_on, one row per resource the attempt used or ran on.
CREATE TABLE IF NOT EXISTS attempt_infra (
  attempt_id  bigint NOT NULL REFERENCES attempt,
  infra_id    bigint NOT NULL REFERENCES infra,
  role        text   NOT NULL,           -- catalog | object_store | node
  source      text   NOT NULL,           -- conf | pod
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (attempt_id, infra_id, role)
);
CREATE INDEX IF NOT EXISTS attempt_infra_infra_idx ON attempt_infra (infra_id);

-- Failure -> Run / Failure: propagated_from. A hypothesis, never a fact: the upstream
-- run for the same data interval that explains why this failure's input is not there.
CREATE TABLE IF NOT EXISTS failure_propagation (
  failure_id          bigint NOT NULL REFERENCES failures ON DELETE CASCADE,
  upstream_job_id     bigint NOT NULL REFERENCES job,
  upstream_job_run_id bigint REFERENCES job_run,   -- NULL: the run has not been seen
  upstream_failure_id bigint REFERENCES failures,
  upstream_state      text   NOT NULL CHECK (upstream_state IN ('failed', 'running', 'missing')),
  via                 text   NOT NULL,   -- dag | dataset
  confidence          real,
  method              text   NOT NULL DEFAULT 'rule' CHECK (method IN ('rule', 'human')),
  observed_at         timestamptz NOT NULL,
  PRIMARY KEY (failure_id, upstream_job_id, via)
);

-- What the scheduler said about the task (upstream task ids, Asset URIs), kept with a
-- failure queued for the side judge, so that judging it later records the same edges.
ALTER TABLE judge_queue ADD COLUMN IF NOT EXISTS lineage jsonb;

-- ---------------------------------------------------------------- generic views

-- Every node as (node_type, node_id, label, props). node_id is '<type>:<key>'.
CREATE OR REPLACE VIEW graph_node AS
  SELECT 'Job' AS node_type, 'job:' || job_id AS node_id,
         job_name AS label,
         jsonb_build_object('scheduler', scheduler, 'workflow_id', workflow_id,
                            'task_id', task_id, 'job_type', job_type) AS props
  FROM job
  UNION ALL
  SELECT 'Run', 'run:' || job_run_id, external_run_id,
         jsonb_build_object('map_index', map_index, 'interval_start', interval_start,
                            'interval_end', interval_end)
  FROM job_run
  UNION ALL
  SELECT 'Attempt', 'attempt:' || attempt_id, 'try ' || try_number,
         jsonb_build_object('state', state, 'submitted_at', submitted_at,
                            'duration_s', duration_s)
  FROM attempt
  UNION ALL
  SELECT 'Failure', 'failure:' || failure_id, COALESCE(error_code, 'unclassified'),
         jsonb_build_object('error_code', error_code, 'failure_mode', failure_mode,
                            'failed_at', failed_at, 'collected_at', collected_at,
                            'resource_key', resource_key)
  FROM failures
  UNION ALL
  SELECT 'Signal', 'signal:' || failure_id || ':' || key, key,
         jsonb_build_object('kind', kind, 'source', source)
  FROM signals
  UNION ALL
  SELECT 'Dataset', 'dataset:' || dataset_id, identifier, jsonb_build_object('kind', kind)
  FROM dataset
  UNION ALL
  SELECT 'Infra', 'infra:' || infra_id, name, jsonb_build_object('kind', kind)
  FROM infra
  UNION ALL
  SELECT 'Cause', 'cause:' || error_code, error_code, '{}'::jsonb
  FROM error_types
  UNION ALL
  SELECT 'Candidate', 'candidate:' || candidate_id, kind || COALESCE(' ' || target_path, ''),
         jsonb_build_object('position', position, 'eligible', eligible, 'to_value', to_value,
                            'delay_s', delay_s)
  FROM candidate
  UNION ALL
  SELECT 'Judgment', 'judgment:' || judgment_id, judge || ' ' || COALESCE(score::text, status),
         jsonb_build_object('judge', judge, 'judge_version', judge_version, 'score', score,
                            'status', status)
  FROM judgment
  UNION ALL
  SELECT 'Decision', 'decision:' || decision_id, action,
         jsonb_build_object('decided_by', decided_by, 'mode', mode, 'reason', reason)
  FROM decision
  UNION ALL
  SELECT 'Outcome', 'outcome:' || decision_id, status,
         jsonb_build_object('env', env)
  FROM outcome
  UNION ALL
  SELECT 'Incident', 'incident:' || incident_id,
         error_code || COALESCE(' ' || resource_key, ''),
         jsonb_build_object('status', status, 'confidence', confidence, 'opened_at', opened_at)
  FROM incident;

-- Every edge as (src, rel, dst, props, observed_at). observed_at is NULL where the edge
-- is a plain foreign key of a ledger row (it is as old as the row).
CREATE OR REPLACE VIEW graph_edge AS
  SELECT 'job:' || job_id AS src, 'has_run' AS rel, 'run:' || job_run_id AS dst,
         '{}'::jsonb AS props, NULL::timestamptz AS observed_at
  FROM job_run
  UNION ALL
  SELECT 'run:' || job_run_id, 'has_attempt', 'attempt:' || attempt_id, '{}'::jsonb, NULL
  FROM attempt
  UNION ALL
  SELECT 'attempt:' || attempt_id, 'failed_with', 'failure:' || failure_id, '{}'::jsonb, NULL
  FROM failures WHERE attempt_id IS NOT NULL
  UNION ALL
  SELECT 'failure:' || failure_id, 'has_signal', 'signal:' || failure_id || ':' || key,
         '{}'::jsonb, NULL
  FROM signals
  UNION ALL
  SELECT 'failure:' || failure_id, 'classified_as', 'cause:' || error_code,
         jsonb_build_object('failure_mode', failure_mode, 'classifier_ver', classifier_ver),
         NULL
  FROM failures WHERE error_code IS NOT NULL
  UNION ALL
  SELECT 'job:' || job_id, 'writes', 'dataset:' || dataset_id,
         jsonb_build_object('source', source, 'write_mode', write_mode,
                            'rerun_safe', rerun_safe, 'valid_from', valid_from,
                            'valid_to', valid_to),
         observed_at
  FROM job_output
  UNION ALL
  SELECT 'job:' || job_id, 'reads', 'dataset:' || dataset_id,
         jsonb_build_object('source', source, 'valid_from', valid_from, 'valid_to', valid_to),
         observed_at
  FROM job_input
  UNION ALL
  SELECT 'job:' || job_id, 'depends_on', 'job:' || upstream_job_id,
         jsonb_build_object('source', source, 'valid_from', valid_from, 'valid_to', valid_to),
         observed_at
  FROM job_dependency
  UNION ALL
  SELECT 'dataset:' || dataset_id, relation, 'infra:' || infra_id,
         jsonb_build_object('source', source), observed_at
  FROM dataset_infra
  UNION ALL
  SELECT 'attempt:' || attempt_id, 'occurred_on', 'infra:' || infra_id,
         jsonb_build_object('role', role, 'source', source), observed_at
  FROM attempt_infra
  UNION ALL
  SELECT 'failure:' || failure_id, 'has_candidate', 'candidate:' || candidate_id,
         '{}'::jsonb, NULL
  FROM candidate
  UNION ALL
  SELECT 'candidate:' || candidate_id, 'judged_by', 'judgment:' || judgment_id,
         '{}'::jsonb, NULL
  FROM judgment
  UNION ALL
  SELECT 'failure:' || failure_id, 'decided', 'decision:' || decision_id, '{}'::jsonb, NULL
  FROM decision
  UNION ALL
  SELECT 'decision:' || decision_id, 'chose', 'candidate:' || candidate_id, '{}'::jsonb, NULL
  FROM decision WHERE candidate_id IS NOT NULL
  UNION ALL
  SELECT 'decision:' || decision_id, 'executed_as', 'attempt:' || attempt_id, '{}'::jsonb, NULL
  FROM attempt WHERE decision_id IS NOT NULL
  UNION ALL
  SELECT 'decision:' || decision_id, 'resulted_in', 'outcome:' || decision_id, '{}'::jsonb, NULL
  FROM outcome
  UNION ALL
  SELECT 'failure:' || m.failure_id, 'member_of', 'incident:' || m.incident_id,
         jsonb_build_object('method', m.method, 'confidence', m.confidence), NULL
  FROM incident_member m
  UNION ALL
  SELECT 'incident:' || incident_id, 'about', 'dataset:' || dataset_id, '{}'::jsonb, NULL
  FROM incident WHERE dataset_id IS NOT NULL
  UNION ALL
  SELECT 'failure:' || failure_id, 'propagated_from',
         COALESCE('failure:' || upstream_failure_id, 'run:' || upstream_job_run_id,
                  'job:' || upstream_job_id),
         jsonb_build_object('via', via, 'upstream_state', upstream_state,
                            'confidence', confidence, 'method', method),
         observed_at
  FROM failure_propagation;
