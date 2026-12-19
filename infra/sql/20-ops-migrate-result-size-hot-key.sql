-- Two rules from the config-validation work (docs/config-validation.md) that go before a
-- rule that is already there: the new rows come from 02-ops-seed.sql, which runs after the
-- migrations and inserts what is absent. This file moves the old rows out of their way.
-- A rule is moved only while it still has the shipped priority and settings, so an operator's
-- own UPDATE is kept. Safe to run again.

-- driver: 1 = the result size limit (new), 2 = the broadcast threshold, 3 = driver.memory.
UPDATE remediation_rules SET priority = 3
WHERE error_code = 'driver' AND priority = 2 AND condition IS NULL
  AND target_path = 'driver.memory'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'driver' AND o.priority = 3);
UPDATE remediation_rules SET priority = 2
WHERE error_code = 'driver' AND priority = 1
  AND condition = 'mode:broadcast_build&conf_set:spark.sql.autoBroadcastJoinThreshold'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'driver' AND o.priority = 2);

-- skew_partition: 1 = the executor heap for a hot key (new), 2 = partitions once, 3 = the heap.
UPDATE remediation_rules SET priority = 3
WHERE error_code = 'skew_partition' AND priority = 2 AND condition IS NULL
  AND target_path = 'executor.memory'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'skew_partition' AND o.priority = 3);
UPDATE remediation_rules SET priority = 2
WHERE error_code = 'skew_partition' AND priority = 1
  AND condition = 'not_moved:conf.spark.sql.shuffle.partitions'
  AND NOT EXISTS (SELECT 1 FROM remediation_rules o WHERE o.error_code = 'skew_partition' AND o.priority = 2);

-- The memory step of the executor and driver heaps: 1.5 -> 2 (two steps reach the 4x cap,
-- the three attempts there are). Only a rule that still has its shipped step is changed.
UPDATE remediation_rules
SET step_by = jsonb_set(step_by, '{factor}', '2')
WHERE target_path IN ('executor.memory', 'driver.memory')
  AND error_code IN ('heap', 'driver', 'skew_partition')
  AND step_by = '{"factor": 1.5, "round": "256m", "max_factor": 4, "ceiling": "64g"}'::jsonb;
