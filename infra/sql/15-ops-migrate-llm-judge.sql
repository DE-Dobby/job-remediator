-- A local language model as one more judge (remediator/llm_judge.py, docs/judges.md). Run
-- after 14-ops-migrate-graph.sql; safe to run again.
--
-- judgment.judge may now be 'llm': the score of a model run on this machine, stored like
-- Jev's (judge_version is the model tag, prompt_version says how the number was obtained:
-- from the probabilities of the answer, or self-reported by the model). Nothing reads it.
ALTER TABLE judgment DROP CONSTRAINT IF EXISTS judgment_judge_check;
ALTER TABLE judgment ADD CONSTRAINT judgment_judge_check
  CHECK (judge IN ('rule', 'jev', 'human', 'model', 'llm'));
