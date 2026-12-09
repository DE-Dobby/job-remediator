-- Incidents keyed by the resource a failure points at. Run after
-- 05-ops-migrate-ontology.sql; safe to run again.
--
-- Until now an incident was failures of one error type on one declared write target
-- (dataset_id). A task that cannot open a file, or is refused by a host, has no write
-- target in common with the other tasks that hit the same file or host. What they share
-- is that resource: a normalized key such as 'path:/etc/app/credentials' or
-- 'endpoint:10.0.0.5:8080', written by the job type (evidence `resource.key`).

ALTER TABLE failures ADD COLUMN IF NOT EXISTS resource_key text;
CREATE INDEX IF NOT EXISTS failures_resource_idx ON failures (error_code, resource_key)
  WHERE resource_key IS NOT NULL;

-- An incident has a dataset_id or a resource_key, not both.
ALTER TABLE incident ADD COLUMN IF NOT EXISTS resource_key text;
CREATE INDEX IF NOT EXISTS incident_resource_open_idx ON incident (error_code, resource_key)
  WHERE closed_at IS NULL AND resource_key IS NOT NULL;
