-- The small classifier (remediator/model.py, docs/classifier.md). Run after
-- 12-ops-migrate-advice.sql; safe to run again.
--
-- judgment.features: the features the model was given for one candidate, exactly as
-- they were at judgment time (model.features()), so a later model can be trained on what
-- was seen and a reclassification or a changed rule cannot rewrite history. Names,
-- paths and log text are never in it.
ALTER TABLE judgment ADD COLUMN IF NOT EXISTS features jsonb;

-- The model is one more judge, and it can answer 'no_model' (no model file, too little
-- data for the error type, or a feature it was never trained on): features are stored
-- all the same, which is how the data to train it first accumulates.
ALTER TABLE judgment DROP CONSTRAINT IF EXISTS judgment_judge_check;
ALTER TABLE judgment ADD CONSTRAINT judgment_judge_check
  CHECK (judge IN ('rule', 'jev', 'human', 'model'));
ALTER TABLE judgment DROP CONSTRAINT IF EXISTS judgment_status_check;
ALTER TABLE judgment ADD CONSTRAINT judgment_status_check
  CHECK (status IN ('ok', 'timeout', 'malformed', 'error', 'no_model'));

-- Which trained model scored what. The model file itself is outside the ledger and the
-- repository (REMEDIATOR_MODEL_DIR); its version is the hash of its content.
CREATE TABLE IF NOT EXISTS model_version (
  version         text PRIMARY KEY,
  kind            text NOT NULL CHECK (kind IN ('baseline', 'logistic')),
  feature_version text NOT NULL,
  schema_version  int  NOT NULL,
  training_cut    timestamptz,
  rows            int  NOT NULL,
  evaluation      jsonb NOT NULL,
  trained_at      timestamptz NOT NULL DEFAULT now()
);
