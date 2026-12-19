-- Human notifications and the judge promotion path (docs/notify.md, docs/judges.md). Run
-- after 18-ops-migrate-learning.sql; safe to run again.
--
--  * cascade_policy gets a `judge` (jev, llm or model): the mode and the thresholds are
--    per error type AND per judge. A row is one version; `active` marks the one in force.
--  * policy_history: every change of a policy (set, rollback), who, when, whether it was
--    forced past the promotion check, and the check's numbers at that moment.
--  * decision.decided_by may name any of the judges that tightened a decision.
--  * notification: every attempt to tell a person, one row per channel, with its result.
--    A sent row is what the next call looks at to send nothing twice.

ALTER TABLE cascade_policy ADD COLUMN IF NOT EXISTS judge text NOT NULL DEFAULT 'jev';
ALTER TABLE cascade_policy DROP CONSTRAINT IF EXISTS cascade_policy_judge_check;
ALTER TABLE cascade_policy ADD CONSTRAINT cascade_policy_judge_check
  CHECK (judge IN ('jev', 'llm', 'model'));
-- Migration 05 creates this index on (scope) every time it runs; it is not re-created while
-- one of this name exists, so the new definition keeps the old name.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema()
                   AND indexname = 'cascade_policy_one_active'
                   AND indexdef LIKE '%(scope, judge)%') THEN
    DROP INDEX IF EXISTS cascade_policy_one_active;
    CREATE UNIQUE INDEX cascade_policy_one_active ON cascade_policy (scope, judge) WHERE active;
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS policy_history (
  history_id     bigserial PRIMARY KEY,
  scope          text NOT NULL,
  judge          text NOT NULL,
  action         text NOT NULL CHECK (action IN ('set', 'rollback')),
  policy_id      int  NOT NULL REFERENCES cascade_policy,   -- the version in force after it
  prev_policy_id int  REFERENCES cascade_policy,            -- the one before, if any
  mode           text NOT NULL,
  t_reject       real,
  t_accept       real,
  changed_by     text NOT NULL,
  changed_at     timestamptz NOT NULL DEFAULT now(),
  forced         boolean NOT NULL DEFAULT false,            -- past the promotion check
  check_result   jsonb,                                     -- what the check said then
  note           text
);
CREATE INDEX IF NOT EXISTS policy_history_scope_idx ON policy_history (scope, judge, history_id);

ALTER TABLE decision DROP CONSTRAINT IF EXISTS decision_decided_by_check;
ALTER TABLE decision ADD CONSTRAINT decision_decided_by_check
  CHECK (decided_by IN ('rule', 'jev', 'llm', 'model', 'human'));

CREATE TABLE IF NOT EXISTS notification (
  notification_id bigserial PRIMARY KEY,
  kind            text NOT NULL CHECK (kind IN ('escalate', 'held', 'incident', 'test')),
  channel         text NOT NULL,                  -- log, slack, webhook
  dedupe_key      text NOT NULL,                  -- failure:<id> or incident:<id>
  status          text NOT NULL CHECK (status IN ('sent', 'failed', 'suppressed', 'rate_limited')),
  failure_id      bigint REFERENCES failures ON DELETE SET NULL,
  decision_id     bigint REFERENCES decision ON DELETE SET NULL,
  incident_id     bigint REFERENCES incident ON DELETE SET NULL,
  detail          text,                           -- redacted and short: HTTP status, error class
  attempted_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notification_key_idx ON notification (dedupe_key, channel);
CREATE INDEX IF NOT EXISTS notification_recent_idx ON notification (channel, attempted_at);
-- One sent message per (failure or incident, channel): a race ends in a violation that is
-- caught, never in a second message in the ledger.
CREATE UNIQUE INDEX IF NOT EXISTS notification_one_sent
  ON notification (dedupe_key, channel) WHERE status = 'sent' AND kind <> 'test';
