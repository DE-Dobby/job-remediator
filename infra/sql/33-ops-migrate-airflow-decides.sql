-- A decision the remediator does not act on and has no reason to stop: the scheduler's
-- own retry settings apply (docs/rerun-safety.md).
ALTER TABLE decision ADD COLUMN IF NOT EXISTS airflow_decides boolean NOT NULL DEFAULT false;
-- The rule's wait for a task marked safe to re-run: its retry waits at least this long.
ALTER TABLE decision ADD COLUMN IF NOT EXISTS wait_s int;
-- The task's DAG tag `remediator:rerun-safe`, as last read.
ALTER TABLE job ADD COLUMN IF NOT EXISTS tagged_safe boolean NOT NULL DEFAULT false;
