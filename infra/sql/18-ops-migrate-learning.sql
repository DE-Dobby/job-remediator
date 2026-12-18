-- Keep new errors and how they were resolved (docs/ontology.md, "11. New errors and their
-- resolutions"). Run after 17-ops-migrate-exception-fixes.sql; safe to run again.
--
--  * A failure whose type is unknown, or whose exception is not in the catalog, becomes a
--    candidate Exception (exception_ref.status = 'candidate'): a normalised, redacted
--    template, first and last seen, a count and a few example failure ids.
--  * A person who handles an escalated failure leaves a Resolution: what was done (a
--    config change with key, old and new value; a code, data or infra fix; a re-run as it
--    was; ignore), a note, a link, who and when, and whether the next run succeeded.
--  * Promoting a resolved candidate makes it a catalog entry (status 'promoted', provenance
--    'learned-from-resolution') with approval 'pending' until a person approves it. A
--    promoted entry never turns on a re-run: its fix is recorded as retryable 'depends'.
-- Everything stored here has passed through redact() (remediator/redact.py).

ALTER TABLE exception_ref
  ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'catalog'
      CHECK (status IN ('catalog', 'candidate', 'promoted')),
  ADD COLUMN IF NOT EXISTS first_seen timestamptz,
  ADD COLUMN IF NOT EXISTS last_seen timestamptz,
  ADD COLUMN IF NOT EXISTS seen_count integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS example_failure_ids bigint[] NOT NULL DEFAULT '{}',
  ADD COLUMN IF NOT EXISTS example_text text,
  ADD COLUMN IF NOT EXISTS approval text CHECK (approval IN ('pending', 'approved', 'rejected'));
CREATE INDEX IF NOT EXISTS exception_ref_status_idx ON exception_ref (status);

CREATE TABLE IF NOT EXISTS resolution (
  resolution_id      bigserial PRIMARY KEY,
  failure_id         bigint NOT NULL REFERENCES failures ON DELETE CASCADE,
  exception_id       bigint REFERENCES exception_ref ON DELETE SET NULL,
  action_kind        text NOT NULL CHECK (action_kind IN ('config_change', 'code_fix', 'data_fix',
                                          'infra_fix', 'rerun_as_is', 'ignore')),
  config_key         text,
  old_value          text,
  new_value          text,
  note               text,
  link               text,
  resolved_by        text NOT NULL,
  resolved_at        timestamptz NOT NULL DEFAULT now(),
  next_run_succeeded boolean,            -- NULL until a later attempt of the job is known
  CHECK (action_kind <> 'config_change' OR config_key IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS resolution_failure_idx ON resolution (failure_id);
CREATE INDEX IF NOT EXISTS resolution_exception_idx ON resolution (exception_id);

-- The generic views again, with Resolution nodes and their edges added.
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
  FROM exception_evidence
  UNION ALL
  SELECT 'Resolution', 'resolution:' || resolution_id, action_kind || COALESCE(' ' || config_key, ''),
         jsonb_build_object('action_kind', action_kind, 'resolved_by', resolved_by,
                            'resolved_at', resolved_at, 'link', link,
                            'next_run_succeeded', next_run_succeeded)
  FROM resolution;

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
  FROM exception_evidence
  UNION ALL
  SELECT 'failure:' || failure_id, 'resolved_by', 'resolution:' || resolution_id,
         '{}'::jsonb, resolved_at
  FROM resolution
  UNION ALL
  SELECT 'resolution:' || resolution_id, 'about', 'exception:' || exception_id,
         '{}'::jsonb, resolved_at
  FROM resolution WHERE exception_id IS NOT NULL;
