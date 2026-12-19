-- Which files of infra/sql this database has had applied (`remediator doctor` reads it).
-- Run after 22-ops-migrate-rerun-claim.sql; safe to run again. `remediator db-init` writes
-- one row per file after it ran them; a database made before this migration has no rows
-- until the next db-init.
CREATE TABLE IF NOT EXISTS schema_migration (
  name       text PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);
