-- Additive migration on top of 01-ops-schema.sql. Safe to run any number of times.
-- Nothing is dropped or rewritten; existing rows take the defaults.

-- job_kind: batch or streaming. Only batch is handled today.
-- job_type: which job-type plugin produced the row. Only 'spark' exists today.
-- run_key + attempt: the scheduler-neutral identity of one attempt. run_key groups
--   the attempts of one scheduled run (for Airflow, the DAG run id).
ALTER TABLE failures
  ADD COLUMN IF NOT EXISTS job_kind text NOT NULL DEFAULT 'batch'
    CHECK (job_kind IN ('batch', 'streaming')),
  ADD COLUMN IF NOT EXISTS job_type text NOT NULL DEFAULT 'spark',
  ADD COLUMN IF NOT EXISTS run_key  text,
  ADD COLUMN IF NOT EXISTS attempt  int;
CREATE INDEX IF NOT EXISTS failures_run_idx ON failures (job_name, run_key, attempt);

ALTER TABLE runs
  ADD COLUMN IF NOT EXISTS job_kind text NOT NULL DEFAULT 'batch'
    CHECK (job_kind IN ('batch', 'streaming')),
  ADD COLUMN IF NOT EXISTS job_type text NOT NULL DEFAULT 'spark',
  ADD COLUMN IF NOT EXISTS run_key  text,
  ADD COLUMN IF NOT EXISTS attempt  int;

-- Error codes belong to a job type: 'heap' means nothing for a SQL engine.
ALTER TABLE error_types
  ADD COLUMN IF NOT EXISTS job_type text NOT NULL DEFAULT 'spark';

-- job_overrides: from one row per job to one row per (job, setting, run).
--   A row is written when a judgment changes a setting; run_key is the run that did it.
--   succeeded_at IS NULL      pending: applied only to later attempts of the same run
--   succeeded_at IS NOT NULL  verified: that run succeeded with it, so every later run
--                             of the job applies it until a human folds it into the job
-- Rows from before this migration get run_key ''. Those already marked succeeded keep
-- applying; pending ones belonged to a run that is over and are no longer applied.
ALTER TABLE job_overrides
  ADD COLUMN IF NOT EXISTS run_key text NOT NULL DEFAULT '';
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_index
             WHERE indrelid = 'job_overrides'::regclass AND indisprimary AND indnatts = 1) THEN
    ALTER TABLE job_overrides DROP CONSTRAINT job_overrides_pkey;
    ALTER TABLE job_overrides ADD PRIMARY KEY (job_name, target_path, run_key);
  END IF;
END $$;
