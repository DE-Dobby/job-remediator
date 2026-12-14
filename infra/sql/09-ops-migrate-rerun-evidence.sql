-- What a failed attempt showed about its write. Run after 08-ops-migrate-rerun-safety.sql;
-- safe to run again.
--
-- A job whose outputs are not re-run safe is still re-run when the failed attempt had
-- not reached its write. The decision keeps what was found, whether it allowed the
-- re-run or refused it; NULL when the outputs are safe and nothing was asked.
--   allowed  not_started, no_write_query, write_stage_not_started (the attempt itself),
--            not_committed (every output's commit_check), listed_error
--            (REMEDIATOR_NO_WRITE_ERRORS)
--   refused  write_completed, commit_logged, committed; command_ran, write_stage_started,
--            side_effect_stage, output_recorded, commit_started; still_running;
--            no_evidence, evidence_off, no_history, event_log_incomplete, executions_missing,
--            jobs_missing
-- The list is the code's (the job type's), so it is not a CHECK here.

ALTER TABLE decision ADD COLUMN IF NOT EXISTS rerun_evidence text;

-- A job that writes outside Spark's writers (its own client in a UDF, a database
-- driver, an API) leaves nothing in the attempt's record to read. Its output says so,
-- and the attempt is then never taken as "wrote nothing" once it had started.
ALTER TABLE job_output
  ADD COLUMN IF NOT EXISTS write_evidence text NOT NULL DEFAULT 'on'
    CHECK (write_evidence IN ('on', 'off'));
