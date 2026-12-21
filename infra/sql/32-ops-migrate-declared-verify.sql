-- A declaration may say how to verify each run of a task (docs/verification.md).
ALTER TABLE job_output ADD COLUMN IF NOT EXISTS verify jsonb;
-- Two runs must never fill in the same table name, even before either writes. Only the
-- first submitted attempt of a run reserves; its retries keep the table.
CREATE UNIQUE INDEX IF NOT EXISTS one_run_per_declared_table
    ON attempt ((verification->>'reserves'))
    WHERE verification->>'reserves' IS NOT NULL;
