-- Existing declarations have not been reviewed for effects outside Spark.
ALTER TABLE job_output ADD COLUMN IF NOT EXISTS external_writes text NOT NULL DEFAULT 'unknown'
    CHECK (external_writes IN ('unknown','none','idempotent','unsafe'));
ALTER TABLE decision ADD COLUMN IF NOT EXISTS output_snapshot jsonb;

CREATE TABLE IF NOT EXISTS review_action (
    digest text PRIMARY KEY,
    decision_id bigint NOT NULL REFERENCES decision,
    target jsonb NOT NULL,
    purpose text NOT NULL CHECK (purpose IN ('approve','appropriate','inappropriate')),
    expires_at timestamptz NOT NULL,
    actor text,
    used_at timestamptz,
    result text,
    UNIQUE (decision_id, purpose)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_feedback ON review_action(decision_id)
    WHERE purpose <> 'approve' AND used_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS dispatch_audit (
    decision_id bigint NOT NULL REFERENCES decision,
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    via text NOT NULL,
    allowed boolean NOT NULL,
    detail text NOT NULL
);
