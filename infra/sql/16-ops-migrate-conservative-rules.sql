-- Cross-review of the exception catalog (docs/evaluation.md): two shipped defaults become
-- more conservative. Run after 15-ops-migrate-llm-judge.sql; safe to run again.
-- A rule is changed only while it still has the shipped default, so an operator's own
-- UPDATE is kept. (The new error types and the same defaults on a fresh database come
-- from 02-ops-seed.sql, which runs after the migrations.)

-- A missing input path: a human looks, unless the graph says the upstream is late.
UPDATE remediation_rules SET action = 'escalate', delay_s = NULL
WHERE error_code = 'source_missing' AND priority = 1
  AND action = 'retry_after' AND delay_s = 600;

-- An evicted pod's re-run waits for the node pressure to clear.
UPDATE remediation_rules SET action = 'retry_after', delay_s = 120, jitter_s = 60
WHERE error_code = 'pod_evicted' AND priority = 1 AND action = 'retry';
