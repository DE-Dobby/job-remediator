-- Additive migration on top of 03-ops-migrate-seams.sql. Safe to run any number of times.
-- Nothing is dropped or rewritten; existing rules become action 'adjust', which is what
-- they always were.

-- A rule now says what to do, not only which setting to move:
--   adjust       change one setting one step and re-run (the only kind before this)
--   retry        re-run as-is: the cause is expected to be gone (commit conflict, eviction)
--   retry_after  re-run as-is after delay_s seconds (throttling, upstream data not landed)
--   escalate     do not re-run; the failure waits for a human (code, dependency, unknown)
-- max_retries caps the as-is re-runs of one run for this rule; NULL means the global
-- cap (REMEDIATOR_MAX_ASIS_RETRIES).
ALTER TABLE remediation_rules
  ADD COLUMN IF NOT EXISTS action text NOT NULL DEFAULT 'adjust'
    CHECK (action IN ('adjust', 'retry', 'retry_after', 'escalate')),
  ADD COLUMN IF NOT EXISTS delay_s     int CHECK (delay_s > 0),
  ADD COLUMN IF NOT EXISTS max_retries int CHECK (max_retries >= 0);

-- Only an adjust rule has a lever.
ALTER TABLE remediation_rules
  ALTER COLUMN target_path DROP NOT NULL,
  ALTER COLUMN direction   DROP NOT NULL,
  ALTER COLUMN steps       DROP NOT NULL;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
                 WHERE conname = 'remediation_rules_action_shape'
                   AND conrelid = 'remediation_rules'::regclass) THEN
    ALTER TABLE remediation_rules ADD CONSTRAINT remediation_rules_action_shape CHECK (
      ((action = 'adjust' AND num_nulls(target_path, direction, steps) = 0)
       OR (action <> 'adjust' AND num_nonnulls(target_path, direction, steps) = 0))
      AND (action = 'retry_after') = (delay_s IS NOT NULL));
  END IF;
END $$;

-- What the rule said and what was finally done with the failure.
--   action / delay_s   the matching rule's action (the suggestion)
--   decision           what judge() did: the action, or 'escalate' when a stop condition
--                      overrode it. NULL: stored but never judged (CLI, safety net).
--   decision_reason    why, in the words the scheduler was given
-- The work queue for a human is: WHERE decision = 'escalate'.
ALTER TABLE failures
  ADD COLUMN IF NOT EXISTS action          text,
  ADD COLUMN IF NOT EXISTS delay_s         int,
  ADD COLUMN IF NOT EXISTS decision        text,
  ADD COLUMN IF NOT EXISTS decision_reason text;
CREATE INDEX IF NOT EXISTS failures_decision_idx ON failures (decision, failed_at DESC);
