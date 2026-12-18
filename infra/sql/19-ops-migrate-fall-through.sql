-- Rules that give way to the next lever (rules.py): `not_moved:<path>` conditions and
-- `fall_through`, from the config-change validation (docs/config-validation.md).
-- Run after 18-ops-migrate-learning.sql; safe to run again.
--
-- The new rules themselves come from 02-ops-seed.sql, which runs after the migrations and
-- inserts what is absent. This file makes room for them in a ledger that has the old ones:
-- a rule is moved only while it still has the shipped default, so an operator's own UPDATE
-- is kept.

-- A rule whose lever has no step left escalates, unless it falls through to the next rule.
ALTER TABLE remediation_rules ADD COLUMN IF NOT EXISTS fall_through boolean NOT NULL DEFAULT false;

-- driver: the broadcast threshold goes before the driver heap (priority 1).
UPDATE remediation_rules SET priority = 2
WHERE error_code = 'driver' AND priority = 1 AND condition IS NULL
  AND target_path = 'driver.memory'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'driver' AND o.priority = 2);

-- python_mem: two rules for a killed container go before the default Arrow batch rule.
UPDATE remediation_rules SET priority = 4
WHERE error_code = 'python_mem' AND priority = 2 AND condition IS NULL
  AND target_path = 'conf.spark.sql.execution.arrow.maxBytesPerBatch'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'python_mem' AND o.priority = 4);

-- skew_partition: the partition count is moved once; after that the executor heap (priority 2).
UPDATE remediation_rules SET condition = 'not_moved:conf.spark.sql.shuffle.partitions'
WHERE error_code = 'skew_partition' AND priority = 1 AND condition IS NULL
  AND target_path = 'conf.spark.sql.shuffle.partitions';
