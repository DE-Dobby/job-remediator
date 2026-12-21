-- The one retry with more memory a run may get after an out-of-memory failure
-- (remediator/oom_retry.py). The primary key is what makes it once per run, across
-- restarts and concurrent judgments.
CREATE TABLE IF NOT EXISTS oom_retry (
  job_run_id  bigint PRIMARY KEY,
  decision_id bigint NOT NULL REFERENCES decision,
  try_number  int    NOT NULL,          -- the failed attempt the retry answers
  target_path text   NOT NULL,
  from_value  text,
  to_value    text   NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);
