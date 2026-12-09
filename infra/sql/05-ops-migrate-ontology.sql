-- Migration on top of 04-ops-migrate-actions.sql: the first version of docs/ontology.md
-- (section 8). Safe to run any number of times. No row and no column is dropped.
-- Two constraints are replaced, as the design asks (section 4):
--   failures.app_name UNIQUE          -> unique on the unit identity (cluster, namespace, uid)
--   job_overrides (job_name, ...) key -> unique on (job_id, target_path, job_run_id)
-- `runs` is no longer written; `attempt` takes its place. Its rows stay for reading.

-- ---------------------------------------------------------------- identity (2.1)

-- One schedulable job in one place. job_name is a label; the external ids are the key.
CREATE TABLE IF NOT EXISTS job (
  job_id      bigserial PRIMARY KEY,
  scheduler   text NOT NULL,             -- instance: 'airflow:local', 'manual'
  workflow_id text NOT NULL,             -- Airflow dag_id; '' for a job run by hand
  task_id     text NOT NULL,
  job_name    text NOT NULL,
  job_type    text NOT NULL DEFAULT 'spark',
  job_kind    text NOT NULL DEFAULT 'batch' CHECK (job_kind IN ('batch', 'streaming')),
  UNIQUE (scheduler, workflow_id, task_id)
);

-- One scheduled run of a job. An attempt without an external run id gets no row.
CREATE TABLE IF NOT EXISTS job_run (
  job_run_id      bigserial PRIMARY KEY,
  job_id          bigint NOT NULL REFERENCES job,
  external_run_id text   NOT NULL CHECK (external_run_id NOT IN ('', 'unknown')),
  map_index       int    NOT NULL DEFAULT -1,
  interval_start  timestamptz,
  interval_end    timestamptz,
  UNIQUE (job_id, external_run_id, map_index)
);

-- One try within a run (was `runs`). decision_id, settings and submitted_at are
-- written once, at submit, and never replaced: they are the Execution of a Decision.
CREATE TABLE IF NOT EXISTS attempt (
  attempt_id     bigserial PRIMARY KEY,
  job_run_id     bigint NOT NULL REFERENCES job_run,
  try_number     int    NOT NULL,
  generation     int    NOT NULL DEFAULT 0,
  decision_id    bigint,                 -- the decision this attempt executes (FK below)
  settings       jsonb,                  -- every override it was submitted with
  submitted_at   timestamptz,
  unit_cluster   text,
  unit_namespace text,
  unit_uid       text,
  unit_name      text,                   -- label; unique only inside one namespace
  state          text,
  ended_at       timestamptz,
  duration_s     numeric(10,1),
  core_hours     numeric(12,6),
  UNIQUE (job_run_id, try_number, generation)
);
CREATE INDEX IF NOT EXISTS attempt_decision_idx ON attempt (decision_id);
CREATE UNIQUE INDEX IF NOT EXISTS attempt_unit_idx
  ON attempt (unit_cluster, unit_namespace, unit_uid) WHERE unit_uid IS NOT NULL;

-- A failure is keyed by the unit that failed, not by its name. attempt_id NULL: the
-- failure was collected from outside (CLI) and matches no attempt; it is stored and
-- classified, never decided on and never counted in outcomes.
ALTER TABLE failures
  ADD COLUMN IF NOT EXISTS job_id         bigint REFERENCES job,
  ADD COLUMN IF NOT EXISTS job_run_id     bigint REFERENCES job_run,
  ADD COLUMN IF NOT EXISTS attempt_id     bigint REFERENCES attempt,
  ADD COLUMN IF NOT EXISTS unit_cluster   text NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS unit_namespace text NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS unit_uid       text,
  ADD COLUMN IF NOT EXISTS classifier_ver text;
-- Rows from before this migration have no uid; their name stood in for it.
UPDATE failures SET unit_uid = 'name:' || app_name WHERE unit_uid IS NULL;
ALTER TABLE failures ALTER COLUMN unit_uid SET NOT NULL;
ALTER TABLE failures DROP CONSTRAINT IF EXISTS failures_app_name_key;
CREATE UNIQUE INDEX IF NOT EXISTS failures_unit_idx
  ON failures (unit_cluster, unit_namespace, unit_uid);
CREATE INDEX IF NOT EXISTS failures_app_name_idx   ON failures (app_name);
CREATE INDEX IF NOT EXISTS failures_job_failed_idx ON failures (job_id, failed_at);
CREATE INDEX IF NOT EXISTS failures_code_time_idx  ON failures (error_code, failed_at);
CREATE INDEX IF NOT EXISTS failures_job_run_idx    ON failures (job_run_id, attempt);

-- ---------------------------------------------------------------- structure

CREATE TABLE IF NOT EXISTS dataset (
  dataset_id bigserial PRIMARY KEY,
  kind       text NOT NULL CHECK (kind IN ('iceberg_table', 'path', 'jdbc_table')),
  identifier text NOT NULL,              -- catalog.namespace.table, or a path
  UNIQUE (kind, identifier)
);

-- The `writes` edge, with re-run safety (2.3). Declared by hand; nothing parses it.
-- A job is re-run safe only if it has outputs valid now and every one says 'yes'.
CREATE TABLE IF NOT EXISTS job_output (
  job_id       bigint NOT NULL REFERENCES job,
  dataset_id   bigint NOT NULL REFERENCES dataset,
  valid_from   timestamptz NOT NULL,
  valid_to     timestamptz,              -- NULL = still valid
  source       text NOT NULL DEFAULT 'declared',
  write_mode   text NOT NULL DEFAULT 'unknown'
    CHECK (write_mode IN ('append', 'overwrite_partition', 'merge', 'unknown')),
  rerun_safe   text NOT NULL DEFAULT 'unknown' CHECK (rerun_safe IN ('yes', 'no', 'unknown')),
  commit_check text,
  PRIMARY KEY (job_id, dataset_id, source, valid_from)
);
CREATE INDEX IF NOT EXISTS job_output_dataset_idx ON job_output (dataset_id);

-- ---------------------------------------------------------------- evidence

-- Observed facts with keys from a fixed vocabulary. Free text is not a signal.
CREATE TABLE IF NOT EXISTS signals (
  failure_id bigint NOT NULL REFERENCES failures ON DELETE CASCADE,
  key        text   NOT NULL,            -- e.g. exit_code=137, exception=CommitFailedException
  kind       text   NOT NULL,
  value      text,
  source     text   NOT NULL,            -- cr | pod | log | history | task_log
  PRIMARY KEY (failure_id, key)
);
CREATE INDEX IF NOT EXISTS signals_key_idx ON signals (key);

-- Where a rule comes from: 'reproduced' on a cluster, or 'by_name' from documentation.
ALTER TABLE error_types
  ADD COLUMN IF NOT EXISTS provenance text NOT NULL DEFAULT 'by_name'
    CHECK (provenance IN ('reproduced', 'by_name'));

-- Delays an as-is rule allows as alternatives to its own answer, in seconds. They
-- only make candidates for scoring (6.3); the rule's own action is unchanged.
ALTER TABLE remediation_rules
  ADD COLUMN IF NOT EXISTS allowed_delays jsonb;

-- A retry_after rule may spread its re-runs: each failure waits delay_s plus 0..jitter_s
-- seconds (fixed per failure), so jobs that failed together do not all come back at
-- the same second.
ALTER TABLE remediation_rules
  ADD COLUMN IF NOT EXISTS jitter_s int CHECK (jitter_s >= 0);

-- ---------------------------------------------------------------- judgment (2.2)

-- One concrete action for one failure, with a copy of the rule it came from.
CREATE TABLE IF NOT EXISTS candidate (
  candidate_id      bigserial PRIMARY KEY,
  failure_id        bigint NOT NULL REFERENCES failures,
  candidate_key     text   NOT NULL,     -- normalised: kind|target_path|to|delay_s
  kind              text   NOT NULL CHECK (kind IN ('adjust', 'retry', 'retry_after')),
  target_path       text,
  from_value        text,
  to_value          text,
  delay_s           int,
  rule_id           int,
  rule_snapshot     jsonb  NOT NULL,     -- the rule as it was
  position          int    NOT NULL,     -- 1 = the rule's answer
  eligible          boolean NOT NULL,    -- result of the code checks (6.3)
  ineligible_reason text,
  UNIQUE (failure_id, candidate_key)
);

-- Thresholds and mode. Thresholds stay NULL until they are tuned on stored outcomes.
CREATE TABLE IF NOT EXISTS cascade_policy (
  policy_id serial PRIMARY KEY,
  scope     text NOT NULL DEFAULT 'all', -- 'all' or an error_code
  t_reject  real,
  t_accept  real,
  mode      text NOT NULL CHECK (mode IN ('shadow', 'suggest', 'auto')),
  active    boolean NOT NULL DEFAULT false,
  tuned_on  text,
  CHECK ((t_reject IS NULL AND t_accept IS NULL)
         OR (0 <= t_reject AND t_reject < t_accept AND t_accept <= 1))
);
CREATE UNIQUE INDEX IF NOT EXISTS cascade_policy_one_active ON cascade_policy (scope) WHERE active;
INSERT INTO cascade_policy (scope, mode, active)
SELECT 'all', 'shadow', true
WHERE NOT EXISTS (SELECT 1 FROM cascade_policy WHERE scope = 'all');

-- One judge's answer about one candidate. A repeated call finds its row and does not
-- ask again. status is what happened to the call; score is set only for 'ok'.
CREATE TABLE IF NOT EXISTS judgment (
  judgment_id    bigserial PRIMARY KEY,
  candidate_id   bigint NOT NULL REFERENCES candidate,
  judge          text   NOT NULL CHECK (judge IN ('rule', 'jev', 'human')),
  judge_version  text   NOT NULL,        -- model id, or who
  prompt_version text   NOT NULL DEFAULT '',
  policy_id      int REFERENCES cascade_policy,   -- thresholds in force at the time
  score          real CHECK (score BETWEEN 0 AND 1),
  answer         text CHECK (answer IN ('yes', 'no')),
  status         text NOT NULL CHECK (status IN ('ok', 'timeout', 'malformed', 'error')),
  context        jsonb,                  -- exactly what was sent (6.1)
  context_as_of  timestamptz NOT NULL,   -- no fact in it is newer than this
  cost_usd       numeric(12,8),
  input_tokens   int,
  output_tokens  int,
  latency_ms     int,
  created_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (candidate_id, judge, judge_version, prompt_version)
);

-- What was decided for a failure. Insert only; failure_id is the idempotency key.
-- error_code, failure_mode and classifier_ver are copied: a later reclassify changes
-- the failure row, not what the decision was made on.
CREATE TABLE IF NOT EXISTS decision (
  decision_id    bigserial PRIMARY KEY,
  failure_id     bigint NOT NULL UNIQUE REFERENCES failures,
  action         text   NOT NULL CHECK (action IN ('adjust', 'retry', 'retry_after', 'escalate')),
  candidate_id   bigint REFERENCES candidate,      -- NULL for escalate
  decided_by     text   NOT NULL CHECK (decided_by IN ('rule', 'jev', 'human')),
  policy_id      int REFERENCES cascade_policy,
  mode           text   NOT NULL,
  reason         text   NOT NULL,
  suggestion_id  bigint REFERENCES candidate,      -- what Jev would have chosen
  error_code     text,
  failure_mode   text,
  classifier_ver text,
  decided_at     timestamptz NOT NULL DEFAULT now()
);
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'attempt_decision_fk'
                   AND conrelid = 'attempt'::regclass) THEN
    ALTER TABLE attempt ADD CONSTRAINT attempt_decision_fk
      FOREIGN KEY (decision_id) REFERENCES decision;
  END IF;
END $$;

-- What was observed after a decision. Only succeeded, failed_same and failed_other are
-- results; pending, unobserved, cancelled and not_run are never counted against an action.
CREATE TABLE IF NOT EXISTS outcome (
  decision_id      bigint PRIMARY KEY REFERENCES decision,
  status           text NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed_same',
                     'failed_other', 'unobserved', 'cancelled', 'not_run')),
  observe_until    timestamptz,          -- end of the observation window
  observed_at      timestamptz,
  output_check     text,                 -- passed | failed | none
  appropriate      text CHECK (appropriate IN ('yes', 'no')),   -- human label
  safety_violation text,
  env              text NOT NULL         -- production | reproduction
);
CREATE INDEX IF NOT EXISTS outcome_pending_idx ON outcome (observe_until) WHERE status = 'pending';

-- job_overrides: keyed by the internal ids. Rows from before this migration have no
-- job_id and are no longer applied: their job name does not say which job they meant.
ALTER TABLE job_overrides
  ADD COLUMN IF NOT EXISTS override_id bigserial,
  ADD COLUMN IF NOT EXISTS job_id      bigint REFERENCES job,
  ADD COLUMN IF NOT EXISTS job_run_id  bigint REFERENCES job_run,
  ADD COLUMN IF NOT EXISTS decision_id bigint REFERENCES decision,
  ADD COLUMN IF NOT EXISTS reviewed_by text,          -- needed before a model's value
  ADD COLUMN IF NOT EXISTS reviewed_at timestamptz;   -- applies to later runs
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_index
             WHERE indrelid = 'job_overrides'::regclass AND indisprimary AND indnatts > 1) THEN
    ALTER TABLE job_overrides DROP CONSTRAINT job_overrides_pkey;
    ALTER TABLE job_overrides ADD PRIMARY KEY (override_id);
  END IF;
END $$;
CREATE UNIQUE INDEX IF NOT EXISTS job_overrides_key_idx
  ON job_overrides (job_id, target_path, job_run_id);

-- ---------------------------------------------------------------- incident

-- An inferred group of failures: a guess with a confidence, first used to send one
-- alert instead of N. alerted_at marks that the group's one alert went out.
CREATE TABLE IF NOT EXISTS incident (
  incident_id bigserial PRIMARY KEY,
  error_code  text NOT NULL,
  dataset_id  bigint REFERENCES dataset,
  status      text NOT NULL CHECK (status IN ('suspected', 'confirmed', 'rejected', 'closed')),
  confidence  real,
  opened_at   timestamptz NOT NULL,
  closed_at   timestamptz,
  alerted_at  timestamptz
);
CREATE INDEX IF NOT EXISTS incident_open_idx ON incident (dataset_id, error_code) WHERE closed_at IS NULL;
CREATE TABLE IF NOT EXISTS incident_member (
  incident_id bigint NOT NULL REFERENCES incident,
  failure_id  bigint NOT NULL REFERENCES failures,
  method      text   NOT NULL CHECK (method IN ('rule', 'human')),
  confidence  real,
  PRIMARY KEY (incident_id, failure_id)
);
CREATE INDEX IF NOT EXISTS incident_member_failure_idx ON incident_member (failure_id);
