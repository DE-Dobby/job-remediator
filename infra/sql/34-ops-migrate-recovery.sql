-- Late recovery (docs/late-recovery.md). One row per task try that ran out of retries and
-- is being kept alive with Airflow's reschedule: the deadline and the number of late runs
-- live here, so neither restarts when a process does.
CREATE TABLE IF NOT EXISTS recovery (
  job_run_id  bigint NOT NULL REFERENCES job_run ON DELETE CASCADE,
  try_number  int NOT NULL,
  failure_id  bigint REFERENCES failures ON DELETE SET NULL,
  runs        int NOT NULL DEFAULT 0,        -- late runs asked for so far
  deadline    timestamptz NOT NULL,
  state       text NOT NULL DEFAULT 'waiting'
              CHECK (state IN ('waiting', 'recovered', 'gave_up')),
  reason      text,
  started_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_run_id, try_number)
);
CREATE INDEX IF NOT EXISTS recovery_started_idx ON recovery (started_at);

-- Downstream tasks started again after the task above them recovered: one row per
-- recovered try, so the same success is acted on once.
CREATE TABLE IF NOT EXISTS downstream_restart (
  job_run_id  bigint NOT NULL REFERENCES job_run ON DELETE CASCADE,
  try_number  int NOT NULL,
  tasks       text NOT NULL,                 -- the task ids cleared, comma separated
  state       text NOT NULL DEFAULT 'claimed' CHECK (state IN ('claimed', 'done', 'failed')),
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_run_id, try_number)
);
