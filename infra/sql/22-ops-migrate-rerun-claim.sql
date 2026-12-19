-- One re-run per failed attempt (docs/rerun-guarantee.md). Run after
-- 21-ops-migrate-pause-budget.sql; safe to run again.
--
-- Whoever is about to re-run a failed attempt (the Airflow retry policy, the side judge)
-- first claims it here. The claim is the compare-and-set: the first INSERT wins, every
-- other worker, restart, or second judge of the same failure gets a violation and does not
-- re-run. A claim is never deleted.
--
--   claimed   somebody is re-running it, or died while doing it: not repeated
--   done      the scheduler was asked, and did it
--   refused   the scheduler had moved on (try number, state): nothing was re-run
--   retry     the scheduler could not be reached before anything happened: may be claimed
--             again, by the same decision only
CREATE TABLE IF NOT EXISTS rerun_claim (
  claim_id     bigserial PRIMARY KEY,
  decision_id  bigint NOT NULL UNIQUE REFERENCES decision,
  job_run_id   bigint NOT NULL REFERENCES job_run,
  try_number   int    NOT NULL,                  -- the failed attempt the re-run is for
  generation   int    NOT NULL DEFAULT 0,
  via          text   NOT NULL CHECK (via IN ('airflow_retry', 'side_judge')),
  state        text   NOT NULL DEFAULT 'claimed'
               CHECK (state IN ('claimed', 'done', 'refused', 'retry')),
  claimed_by   text   NOT NULL,                  -- host:pid
  claimed_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  detail       text,
  UNIQUE (job_run_id, try_number, generation)
);
