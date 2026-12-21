-- The daily summary (docs/daily-summary.md): one row per message per channel. The next
-- summary of a channel starts where its last sent one ended, so a channel that was down,
-- or an Airflow that was, loses nothing; the unique index keeps two senders from sending
-- the same period twice.
CREATE TABLE IF NOT EXISTS summary (
  summary_id   bigserial PRIMARY KEY,
  channel      text NOT NULL,                  -- log, slack, webhook
  period_start timestamptz NOT NULL,
  period_end   timestamptz NOT NULL,
  status       text NOT NULL CHECK (status IN ('sending', 'sent', 'failed')),
  open_runs    bigint[] NOT NULL DEFAULT '{}', -- not decided yet: reported again next time
  detail       text,
  at           timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS summary_once
  ON summary (channel, period_start) WHERE status <> 'failed';
