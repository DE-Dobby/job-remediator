-- Re-run safety on the rule path. Run after 07-ops-migrate-recurrence.sql; safe to run
-- again.
--
-- A rule's re-run (adjust, retry, retry_after) runs the whole job again. A job whose
-- outputs are declared rerun_safe = 'no' (job_output) is no longer re-run after a failure
-- that may have left a partial write: the decision becomes 'escalate'. The decision keeps
-- what it saw and why it refused; the sentence itself is decision.reason.

ALTER TABLE decision
  ADD COLUMN IF NOT EXISTS rerun_safe    text CHECK (rerun_safe IN ('yes', 'no', 'unknown')),
  ADD COLUMN IF NOT EXISTS rerun_refused text
    CHECK (rerun_refused IN ('declared_unsafe', 'not_declared_safe'));
