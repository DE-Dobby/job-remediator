-- A failure that recurs across runs. Run after 06-ops-migrate-resource-incidents.sql;
-- safe to run again.
--
-- A cap on as-is re-runs counted inside one run never stops a job whose every scheduled
-- run fails once the same way. When that is seen across runs the decision becomes
-- 'escalate', and the incident the failures belong to remembers which failure said so:
-- that one alerts, the runs after it do not.

ALTER TABLE incident
  ADD COLUMN IF NOT EXISTS escalated_at         timestamptz,
  ADD COLUMN IF NOT EXISTS escalated_failure_id bigint REFERENCES failures;
