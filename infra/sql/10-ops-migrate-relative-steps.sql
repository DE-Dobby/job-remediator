-- Relative steps, the original value of a changed setting, and the re-test of a kept
-- one. Run after 09-ops-migrate-rerun-evidence.sql; safe to run again.

-- ---------------------------------------------------------------- relative steps

-- An adjust rule moves its lever either along fixed values (steps) or by a step
-- relative to the value the job runs with (step_by), so a job of any size has a next
-- step (rules.step_up):
--   {"factor": 1.5, "round": "256m", "max_factor": 4, "ceiling": "64g"}
--   factor | add   multiply the current value, or add to it
--   round          round the result up to a multiple of this
--   at_least       a step never lands below this
--   max_factor     never past this many times the job's original value
--   ceiling        never past this value
ALTER TABLE remediation_rules ADD COLUMN IF NOT EXISTS step_by jsonb;

-- An adjust rule has a lever and one of the two ways to move it.
ALTER TABLE remediation_rules DROP CONSTRAINT IF EXISTS remediation_rules_action_shape;
ALTER TABLE remediation_rules ADD CONSTRAINT remediation_rules_action_shape CHECK (
  ((action = 'adjust' AND num_nulls(target_path, direction) = 0
                      AND num_nonnulls(steps, step_by) = 1
                      AND (step_by IS NULL OR direction = 'up'))
   OR (action <> 'adjust' AND num_nonnulls(target_path, direction, steps, step_by) = 0))
  AND (action = 'retry_after') = (delay_s IS NOT NULL));

-- The seeded memory, overhead and partition rules of a ledger made before this
-- migration. A rule whose steps were changed by hand no longer matches and is left
-- alone. A new ledger gets these values from 02-ops-seed.sql.
UPDATE remediation_rules r
SET steps = NULL, step_by = v.step_by::jsonb,
    step_default = COALESCE(r.step_default, v.step_default)
FROM (VALUES
  ('heap', 1, 'executor.memory', '["512m","640m","1g","1280m","1536m"]',
   '{"factor": 1.5, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL),
  ('driver', 1, 'driver.memory', '["1g","1536m","2g"]',
   '{"factor": 1.5, "round": "256m", "max_factor": 4, "ceiling": "64g"}', NULL),
  ('driver', 0, 'driver.memoryOverhead', '["512m","768m","1g","1536m"]',
   '{"factor": 1.5, "round": "128m", "at_least": "512m", "max_factor": 4, "ceiling": "16g"}',
   NULL),
  ('python_mem', 1, 'conf.spark.executor.pyspark.memory', '["256m","512m","1g"]',
   '{"factor": 2, "round": "128m", "max_factor": 4, "ceiling": "16g"}', NULL),
  ('jvm_overhead', 1, 'executor.memoryOverhead', '["384m","1g","2g"]',
   '{"factor": 2, "round": "128m", "max_factor": 8, "ceiling": "16g"}', '384m'),
  ('skew_partition', 1, 'conf.spark.sql.shuffle.partitions', '["200","400","800"]',
   '{"factor": 2, "at_least": "200", "max_factor": 8, "ceiling": "20000"}', NULL),
  ('disk_space', 1, 'conf.spark.sql.shuffle.partitions', '["200","400","800"]',
   '{"factor": 2, "at_least": "200", "max_factor": 8, "ceiling": "20000"}', NULL)
) AS v (error_code, priority, target_path, steps, step_by, step_default)
WHERE r.error_code = v.error_code AND r.priority = v.priority
  AND r.action = 'adjust' AND r.target_path = v.target_path
  AND r.step_by IS NULL AND r.steps = v.steps::jsonb;

-- ---------------------------------------------------------------- the original value

-- What the job ran with before any override changed the setting: where max_factor is
-- counted from, and where a later step back stops. NULL: not known (the setting was
-- unset and has no known default, or the row is older than this migration).
ALTER TABLE job_overrides ADD COLUMN IF NOT EXISTS original_value text;
ALTER TABLE decision      ADD COLUMN IF NOT EXISTS original_value text;

-- ---------------------------------------------------------------- kept settings

-- A verified override (succeeded_at filled) is applied to every later run of its job.
-- It is re-tested instead of kept for ever: one step back toward original_value, once
-- `successes` runs in a row completed with it, or once expires_at has passed
-- (core.overrides_for).
--   successes   runs in a row that completed with this value; 0 again after a failure
--   held        a step back from this value did not complete: not tried again before
--               expires_at
--   expires_at  when the value is next re-tested whatever happened before. NULL: never
--               (REMEDIATOR_OVERRIDE_TTL_DAYS=0, or verified before this migration)
ALTER TABLE job_overrides
  ADD COLUMN IF NOT EXISTS successes  int NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS held       boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS expires_at timestamptz;

-- One row per step back that was tried: the first attempt of job_run_id was submitted
-- with to_value instead of the kept from_value. Insert once, then only the outcome is
-- filled in.
--   succeeded     the run completed: to_value is the kept value now, or the override is
--                 gone when to_value is the original
--   failed_same   the attempt failed with the error type the override came from
--   failed_other  it failed with another one
--   unobserved    it ended without being judged
-- After anything but 'succeeded' the run goes on with from_value, which stays kept and
-- held. override_id is the kept row; it is not a foreign key, because that row is
-- deleted once it is no longer needed and migrations 03 and 05 rebuild its key when
-- they run again.
CREATE TABLE IF NOT EXISTS override_stepdown (
  stepdown_id    bigserial   PRIMARY KEY,
  override_id    bigint,
  job_id         bigint      NOT NULL REFERENCES job,
  job_run_id     bigint      NOT NULL UNIQUE REFERENCES job_run,
  try_number     int         NOT NULL,
  target_path    text        NOT NULL,
  from_value     text        NOT NULL,
  to_value       text        NOT NULL,
  original_value text        NOT NULL,
  cause          text        NOT NULL CHECK (cause IN ('successes', 'expired')),
  rule_id        int         REFERENCES remediation_rules,
  error_code     text,                 -- the error type the override came from
  started_at     timestamptz NOT NULL DEFAULT now(),
  outcome        text        NOT NULL DEFAULT 'pending'
    CHECK (outcome IN ('pending', 'succeeded', 'failed_same', 'failed_other', 'unobserved')),
  ended_at       timestamptz,
  failure_id     bigint      REFERENCES failures
);
CREATE INDEX IF NOT EXISTS override_stepdown_job_idx
  ON override_stepdown (job_id, target_path, started_at DESC);
