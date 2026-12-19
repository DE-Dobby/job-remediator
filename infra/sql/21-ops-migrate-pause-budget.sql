-- The kill switch and the global budgets (docs/safety-limits.md). Run after
-- 20-ops-migrate-notify-promotion.sql; safe to run again.
--
--  * pause: a switch kept in the ledger, so it works on the next decision of every worker
--    without restarting Airflow. A scope is global, one DAG, or one error type. A row is
--    active until it is resumed or its expires_at has passed (an automatic trip expires by
--    itself; a manual pause never does).
--  * notification.kind may be 'budget' (a re-run budget was used up) or 'trip' (many
--    distinct jobs failed in a short window and the remediator paused itself).
--  * two indexes for the counts the budgets read on every decision that would re-run.

CREATE TABLE IF NOT EXISTS pause (
  pause_id    bigserial PRIMARY KEY,
  scope       text NOT NULL CHECK (scope IN ('global', 'dag', 'error_type')),
  target      text NOT NULL DEFAULT '',           -- dag_id or error_code; '' for global
  reason      text NOT NULL DEFAULT '',
  paused_by   text NOT NULL,
  source      text NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'auto')),
  paused_at   timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz,                        -- NULL: until somebody resumes
  resumed_at  timestamptz,
  resumed_by  text,
  CHECK ((scope = 'global') = (target = ''))
);
CREATE UNIQUE INDEX IF NOT EXISTS pause_one_active ON pause (scope, target)
  WHERE resumed_at IS NULL;

ALTER TABLE notification DROP CONSTRAINT IF EXISTS notification_kind_check;
ALTER TABLE notification ADD CONSTRAINT notification_kind_check
  CHECK (kind IN ('escalate', 'held', 'incident', 'budget', 'trip', 'test'));

CREATE INDEX IF NOT EXISTS decision_decided_at_idx ON decision (decided_at);
CREATE INDEX IF NOT EXISTS failures_collected_idx ON failures (collected_at);
