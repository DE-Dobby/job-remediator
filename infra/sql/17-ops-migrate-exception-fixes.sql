-- Exception -> fix, as part of the graph (docs/evaluation.md, "Exception to fix"). Run
-- after 16-ops-migrate-conservative-rules.sql; safe to run again. Nothing existing changes except
-- that graph_node and graph_edge also read the new tables.
--
-- An Exception is a name a project documents (a Spark error condition, an Iceberg or
-- PyIceberg exception class, an S3 error code, a SQLSTATE): project, version, identifier.
-- It points at the remediator's error type (NULL when the taxonomy has no such kind), and
-- carries the candidate fixes (a knob and a direction, or a plain re-run, or escalate)
-- and Evidence: URLs only, never copied text.
--
-- Provenance. A fix is 'source-backed' when a linked source states or demonstrates it
-- (an official page that names the setting for this very exception, or an accepted
-- answer / fixed issue whose cause names the same kind of fix). Otherwise it is the
-- catalog entry's own: 'agent-judged' (the author's reading of the project's source and
-- documentation, with a confidence), 'codex-reviewed' (a second reader agreed or settled
-- it), 'needs-evidence' (nobody could settle it: escalate), or 'learned-from-resolution'
-- (a person fixed it and it was promoted from the new-error inbox).
-- A catalog entry never says a re-run is safe: rerun_safety is 'conditional' (safe only
-- where the job's declared writes are idempotent, which the ledger knows and this table
-- does not), 'unsafe' (the outcome of the first run is unknown) or 'n/a' (no re-run).

CREATE TABLE IF NOT EXISTS exception_ref (
  exception_id bigserial PRIMARY KEY,
  project      text NOT NULL,            -- spark-error-conditions, iceberg-java, ...
  version      text NOT NULL,            -- the version the identifier was read from
  identifier   text NOT NULL,
  sqlstate     text,
  error_code   text REFERENCES error_types,   -- NULL: no kind in the taxonomy
  rerun        text NOT NULL CHECK (rerun IN ('as_is', 'with_change', 'no', 'depends')),
  review       text,                     -- agreed | adopted | rejected | needs-evidence
  provenance   text NOT NULL CHECK (provenance IN ('source-backed', 'codex-reviewed', 'agent-judged', 'needs-evidence', 'learned-from-resolution')),
  confidence   text NOT NULL CHECK (confidence IN ('high', 'medium', 'low')),
  UNIQUE (project, version, identifier)
);
CREATE INDEX IF NOT EXISTS exception_ref_ident_idx ON exception_ref (identifier);

CREATE TABLE IF NOT EXISTS exception_fix (
  fix_id       bigserial PRIMARY KEY,
  exception_id bigint NOT NULL REFERENCES exception_ref ON DELETE CASCADE,
  action       text NOT NULL CHECK (action IN ('adjust', 'retry', 'retry_after', 'escalate')),
  knob         text NOT NULL DEFAULT '', -- the setting an adjust moves; '' otherwise
  direction    text CHECK (direction IN ('up', 'down')),
  delay_s      integer,                  -- the wait of a retry_after
  retryable    text NOT NULL CHECK (retryable IN ('yes', 'no', 'depends')),
  rerun_safety text NOT NULL CHECK (rerun_safety IN ('conditional', 'unsafe', 'n/a')),
  provenance   text NOT NULL CHECK (provenance IN ('source-backed', 'codex-reviewed', 'agent-judged', 'needs-evidence', 'learned-from-resolution')),
  confidence   text NOT NULL CHECK (confidence IN ('high', 'medium', 'low')),
  UNIQUE (exception_id, action, knob)
);

CREATE TABLE IF NOT EXISTS exception_evidence (
  evidence_id  bigserial PRIMARY KEY,
  exception_id bigint NOT NULL REFERENCES exception_ref ON DELETE CASCADE,
  fix_id       bigint REFERENCES exception_fix ON DELETE CASCADE,  -- NULL: about the exception
  url          text NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('docs', 'source', 'jira', 'github', 'so')),
  relation     text NOT NULL CHECK (relation IN ('documents_exception', 'documents_knob',
                                                 'documents_fix', 'resolved', 'answered',
                                                 'reported')),
  supports_fix boolean NOT NULL DEFAULT false,
  UNIQUE (exception_id, url)
);

-- How often the exception appears in a public corpus, per source.
CREATE TABLE IF NOT EXISTS exception_occurrence (
  exception_id bigint NOT NULL REFERENCES exception_ref ON DELETE CASCADE,
  source       text NOT NULL,
  n            integer NOT NULL,
  PRIMARY KEY (exception_id, source)
);

-- Failure -> Exception: seen_as. Written when the failure is judged, from its signals.
CREATE TABLE IF NOT EXISTS failure_exception (
  failure_id   bigint NOT NULL REFERENCES failures ON DELETE CASCADE,
  exception_id bigint NOT NULL REFERENCES exception_ref ON DELETE CASCADE,
  observed_at  timestamptz NOT NULL,
  PRIMARY KEY (failure_id, exception_id)
);
CREATE INDEX IF NOT EXISTS failure_exception_exc_idx ON failure_exception (exception_id);

-- The generic views again, with Exception, Fix and Evidence nodes and their edges.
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
  FROM incident
  UNION ALL
  SELECT 'Exception', 'exception:' || exception_id, project || ' ' || identifier,
         jsonb_build_object('project', project, 'version', version, 'sqlstate', sqlstate,
                            'rerun', rerun, 'provenance', provenance, 'confidence', confidence)
  FROM exception_ref
  UNION ALL
  SELECT 'Fix', 'fix:' || fix_id, action || COALESCE(' ' || NULLIF(knob, ''), ''),
         jsonb_build_object('direction', direction, 'retryable', retryable,
                            'rerun_safety', rerun_safety, 'provenance', provenance,
                            'confidence', confidence)
  FROM exception_fix
  UNION ALL
  SELECT 'Evidence', 'evidence:' || evidence_id, url,
         jsonb_build_object('kind', kind, 'relation', relation, 'supports_fix', supports_fix)
  FROM exception_evidence;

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
  FROM failure_propagation
  UNION ALL
  SELECT 'failure:' || failure_id, 'seen_as', 'exception:' || exception_id, '{}'::jsonb,
         observed_at
  FROM failure_exception
  UNION ALL
  SELECT 'exception:' || exception_id, 'kind_of', 'cause:' || error_code, '{}'::jsonb, NULL
  FROM exception_ref WHERE error_code IS NOT NULL
  UNION ALL
  SELECT 'exception:' || exception_id, 'has_fix', 'fix:' || fix_id,
         jsonb_build_object('provenance', provenance, 'confidence', confidence), NULL
  FROM exception_fix
  UNION ALL
  SELECT COALESCE('fix:' || fix_id, 'exception:' || exception_id), 'evidenced_by',
         'evidence:' || evidence_id, jsonb_build_object('relation', relation), NULL
  FROM exception_evidence;
