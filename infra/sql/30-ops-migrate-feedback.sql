-- A reviewed fix is evidence for one action, never for every candidate of a failure.
-- Keep unresolved and conflicting interventions visible as a reason to abstain.
CREATE OR REPLACE VIEW candidate_feedback AS
SELECT c.candidate_id, r.verified, r.reviewed_at, r.observed_attempt_id,
       EXISTS (SELECT 1 FROM resolution x WHERE x.failure_id = c.failure_id) AS has_resolution
FROM candidate c
LEFT JOIN resolution_feedback r ON r.failure_id = c.failure_id AND (
    (c.kind = 'adjust' AND r.action_kind = 'config_change'
     AND r.config_key = c.target_path AND r.new_value = c.to_value
     AND r.old_value IS NOT DISTINCT FROM c.from_value)
    OR (c.kind = 'retry' AND r.action_kind = 'rerun_as_is')
);

-- Later reviews must not leak into a training cut. When a label was edited after
-- the cut we no longer know its former value, so the example is left out.
ALTER TABLE outcome ADD COLUMN IF NOT EXISTS feedback_at timestamptz;
CREATE OR REPLACE FUNCTION mark_outcome_feedback() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.feedback_at := clock_timestamp();
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS outcome_feedback_changed ON outcome;
CREATE TRIGGER outcome_feedback_changed
    BEFORE UPDATE OF appropriate, safety_violation ON outcome
    FOR EACH ROW WHEN (OLD.appropriate IS DISTINCT FROM NEW.appropriate
                    OR OLD.safety_violation IS DISTINCT FROM NEW.safety_violation)
    EXECUTE FUNCTION mark_outcome_feedback();
