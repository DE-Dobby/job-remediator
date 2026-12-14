-- Failures waiting for the side judge (remediator/sidejudge.py). Run after
-- 10-ops-migrate-relative-steps.sql; safe to run again.
--
-- In the asynchronous mode the task fails as soon as its failure is queued here, and a
-- separate process judges it, stops what is left of it and, for a re-run, asks the
-- scheduler to run the task again. A row is one failed attempt, as the scheduler names
-- it; the judgment itself is stored as in the synchronous mode (failures, decision).
--
--   pending   queued, not judged yet (or judging failed; `tries` and `last_error` say)
--   judged    decided; a re-run is asked for at not_before (a retry_after's delay)
--   done      nothing more to do: escalated, re-run asked for, or recorded only
CREATE TABLE IF NOT EXISTS judge_queue (
  queue_id       bigserial PRIMARY KEY,
  scheduler      text   NOT NULL,
  workflow_id    text   NOT NULL,
  task_id        text   NOT NULL,
  job            text   NOT NULL,
  job_type       text   NOT NULL,
  run_key        text   NOT NULL,
  map_index      int    NOT NULL DEFAULT -1,
  try_number     int    NOT NULL,
  generation     int    NOT NULL DEFAULT 0,
  interval_start timestamptz,
  interval_end   timestamptz,
  signal         text,                        -- 'timeout': the scheduler ended it
  state          text   NOT NULL DEFAULT 'pending'
                 CHECK (state IN ('pending', 'judged', 'done')),
  queued_at      timestamptz NOT NULL DEFAULT now(),
  not_before     timestamptz NOT NULL DEFAULT now(),
  tries          int    NOT NULL DEFAULT 0,  -- judging attempts that raised
  last_error     text,
  decision_id    bigint REFERENCES decision,
  action         text,                        -- the decision's action
  applied        text,                        -- what was done about it, in words
  done_at        timestamptz,
  UNIQUE (scheduler, workflow_id, task_id, run_key, map_index, try_number, generation)
);
CREATE INDEX IF NOT EXISTS judge_queue_due_idx ON judge_queue (not_before)
  WHERE state <> 'done';
