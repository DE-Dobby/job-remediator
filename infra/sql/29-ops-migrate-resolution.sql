-- A resolution observes exactly one retry. A human separately attests that the
-- fix was applied to the failed input and that the business output was checked.
ALTER TABLE resolution
    ADD COLUMN IF NOT EXISTS observed_attempt_id bigint REFERENCES attempt,
    ADD COLUMN IF NOT EXISTS verified boolean,
    ADD COLUMN IF NOT EXISTS reviewed_by text,
    ADD COLUMN IF NOT EXISTS reviewed_at timestamptz;

-- Do not skip an unfinished, missing or pre-resolution try to find a later success.
-- A missing verification contract needs a human check before it can teach a fix.
CREATE OR REPLACE VIEW resolution_observation AS
SELECT x.resolution_id, f.job_run_id, b.attempt_id AS observed_attempt_id,
       CASE WHEN b.attempt_id IS NOT NULL THEN
           b.state = 'COMPLETED' AND
           (b.verification IS NULL OR COALESCE(b.verification->>'result' = 'complete', false))
       END AS next_run_succeeded,
       b.ended_at,
       CASE x.action_kind
         WHEN 'config_change' THEN
           x.config_key <> '' AND x.old_value <> x.new_value AND
           jsonb_typeof(a.settings) = 'object' AND jsonb_typeof(b.settings) = 'object' AND
           COALESCE(a.settings->>x.config_key,
                    CASE WHEN f.suggest_path = x.config_key THEN f.suggest_from END) = x.old_value AND
           b.settings->>x.config_key = x.new_value AND
           (a.settings - x.config_key) = (b.settings - x.config_key)
         WHEN 'rerun_as_is' THEN
           jsonb_typeof(a.settings) = 'object' AND a.settings = b.settings
         WHEN 'ignore' THEN false
         ELSE true
       END AS action_matches
FROM resolution x
JOIN failures f ON f.failure_id = x.failure_id
LEFT JOIN attempt a ON a.attempt_id = f.attempt_id AND a.job_run_id = f.job_run_id
LEFT JOIN attempt b ON b.job_run_id = a.job_run_id AND b.generation = a.generation
    AND b.try_number = a.try_number + 1
    AND (a.ended_at IS NULL OR a.ended_at <= x.resolved_at)
    AND b.submitted_at > x.resolved_at AND b.ended_at >= b.submitted_at
    AND b.state IN ('COMPLETED', 'FAILED');

-- Repair the legacy boolean on upgrade and maintain it in the same transaction
-- as completion. Invalidate a review if its attempt or result is corrected.
CREATE OR REPLACE FUNCTION refresh_resolution_outcomes(run_id bigint) RETURNS bigint
LANGUAGE sql AS $$
    WITH changed AS (
        UPDATE resolution x
           SET observed_attempt_id = o.observed_attempt_id,
               next_run_succeeded = o.next_run_succeeded,
               verified = NULL, reviewed_by = NULL, reviewed_at = NULL
          FROM resolution_observation o
         WHERE x.resolution_id = o.resolution_id
           AND ($1 IS NULL OR o.job_run_id = $1)
           AND (x.observed_attempt_id IS DISTINCT FROM o.observed_attempt_id
                OR x.next_run_succeeded IS DISTINCT FROM o.next_run_succeeded
                OR (x.verified IS NOT NULL AND o.action_matches IS NOT TRUE))
        RETURNING 1
    ) SELECT count(*) FROM changed
$$;
SELECT refresh_resolution_outcomes(NULL);

CREATE OR REPLACE FUNCTION observe_resolution_retry() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM refresh_resolution_outcomes(NEW.job_run_id);
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS resolution_retry ON attempt;
CREATE TRIGGER resolution_retry
AFTER INSERT OR UPDATE OF submitted_at, ended_at, state, settings, verification ON attempt
FOR EACH ROW WHEN (NEW.try_number > 1)
EXECUTE FUNCTION observe_resolution_retry();

-- Only one action can be credited for a given failure. Recheck the link and
-- current output evidence on every read, including after late corrections.
CREATE OR REPLACE VIEW resolution_feedback AS
SELECT x.resolution_id, x.failure_id, x.action_kind, x.config_key, x.old_value, x.new_value,
       x.observed_attempt_id, x.next_run_succeeded, x.verified, x.reviewed_at
FROM resolution x
JOIN resolution_observation o ON o.resolution_id = x.resolution_id
    AND o.observed_attempt_id = x.observed_attempt_id
    AND o.next_run_succeeded = x.next_run_succeeded AND o.action_matches
WHERE x.verified IS NOT NULL AND x.reviewed_at >= o.ended_at
    AND x.reviewed_by IS NOT NULL AND (NOT x.verified OR x.next_run_succeeded)
    AND NOT EXISTS (SELECT 1 FROM resolution rival
                    WHERE rival.failure_id = x.failure_id AND rival.resolution_id <> x.resolution_id);
