# Re-run safety

`adjust`, `retry` and `retry_after` all run the whole job again. After a failure that
left a partial write, that can duplicate rows, so before a rule's re-run goes ahead the
job's declared outputs (`config/job_outputs.yaml`, loaded with `make outputs`) are read:

| Declared `rerun_safe` | What the rule's re-run becomes |
|---|---|
| `yes` on every output | the re-run, as before |
| `no` on any output | `escalate`, unless the attempt cannot have written anything |
| `unknown`, or the job is not listed | `REMEDIATOR_RERUN_UNKNOWN`: `allow` (default) re-runs as before; any other value treats it like `no` |

## When an attempt cannot have written

This is read from the failed attempt, not from the error type. Three questions, in this
order; the first that answers decides.

**1. Did it start?** It wrote nothing if

- the driver pod never started (still Pending: an image that cannot be pulled, a pod
  that cannot be scheduled);
- no driver pod and no Spark application exist at all (the submit was refused, as
  `quota_exceeded` at submission is);
- the Airflow task runner never started the task body (`scheduler_api_unreachable`).

**2. Had it reached its write?** For a Spark job that ran and has ended, the History
Server's record of the attempt is read: its SQL queries with their plans, its jobs and
its stages, next to the commit lines of the driver log.

| What the attempt shows | Stored as | Re-run of a `no` job |
|---|---|---|
| no query that writes was started | `no_write_query` | yes |
| each query that writes failed before its write stage started | `write_stage_not_started` | yes |
| a query that writes completed; the log shows a finished commit | `write_completed`, `commit_logged` | no |
| the write stage launched a task; a command ran; a stage ran `foreach` or `saveAs`, or recorded output; the log shows a commit started | `write_stage_started`, `command_ran`, `side_effect_stage`, `output_recorded`, `commit_started` | no, unless question 3 clears it |
| the History Server did not answer, the event log was never closed (a killed driver), or queries, jobs or stages are missing | `no_history`, `event_log_incomplete`, `executions_missing`, `jobs_missing` | no, unless question 3 clears it |
| the job was still running when it was read (a timeout) | `still_running` | no |
| a task log, or evidence collected before this was read | `no_evidence` | no, unless question 3 clears it |

A query writes if its plan has one of Spark's write nodes. For a V2 write (`AppendData`,
`OverwriteByExpression`, `OverwritePartitionsDynamic`, `ReplaceData`, `WriteDelta`) and
for a file write in mode `Append` or `ErrorIfExists`, rows reach the target only from
the tasks of the query's last stage and the commit after it. That stage is the one with
the highest id among the query's jobs. If no task of it was launched, or if it is known
to be an earlier stage (it wrote shuffle output, or adaptive execution submitted it),
the write stage had not started. Every other command, an overwriting file write
included (it deletes on the driver first), counts from the moment its query starts.
"No write" is only said from an event log the driver closed, with every query on record.

**3. Does the output say it committed?** If question 2 leaves it open, each declared
output's `commit_check` is asked. It is the name of a check; the command behind it is a
setting of the process that judges, so nothing stored in the ledger is run:

```yaml
outputs:
  - kind: iceberg_table
    identifier: lake.sales.orders
    rerun_safe: "no"
    commit_check: snapshot
```

```sh
export REMEDIATOR_COMMIT_CHECK_SNAPSHOT='/opt/checks/iceberg-snapshot {identifier} {app_id}'
```

The command is split like a shell would and run without one, with `{identifier}`,
`{kind}`, `{app_id}` (the Spark application id), `{unit}`, `{job}`, `{run_key}`,
`{attempt}`, `{started_at}` and `{failed_at}` filled in. It must exit 0 and print
`not_committed` or `committed` as its last line, within
`REMEDIATOR_COMMIT_CHECK_TIMEOUT_S` (60). The re-run goes ahead only if every output of
the job has a check and every check says `not_committed`
(`rerun_evidence = not_committed`). One `committed` refuses (`committed`). Anything else
is no answer and the refusal stands: no check declared, no command set, another exit
code or last line, a timeout, a placeholder with no value for this attempt. No check
ships with the repository; for an Iceberg table it would look for a snapshot whose
summary carries the attempt's `spark.app.id`.

A re-run that goes ahead this way says so in the decision's reason. `commit_conflict`
gets no special treatment: Iceberg's `CommitFailedException` says the commit that failed
did not land, not that the attempt made no earlier commit, and the evidence above tells
the two apart (a writer that had committed before shows `write_completed`). If your
jobs' writes are not visible to Spark at all,
`REMEDIATOR_NO_WRITE_ERRORS=commit_conflict` (comma separated, empty by default) still
takes the listed error types as write-free for every job.

## A job that writes outside Spark

Question 2 sees only writes made through Spark's own writers. A job that writes with
its own client (a database driver or an HTTP call inside a UDF or `foreachPartition`, an
upload from the driver) leaves nothing in the plan, so it is read as **having written
nothing** and, declared `no`, would be re-run after it had already written. Say so on
the job's output:

```yaml
outputs:
  - kind: jdbc_table
    identifier: crm.contacts
    rerun_safe: "no"
    write_evidence: "off"     # default "on"
```

Load it with `make outputs`. One output with `write_evidence: "off"` turns question 2
off for that job (`rerun_evidence = evidence_off`): it is re-run only if the attempt
never started, or if its `commit_check` says it did not commit. To turn it off for
every job, set `REMEDIATOR_WRITE_EVIDENCE=off` (default `on`) in the environment of
the process that judges, or in `.env`.

## What is stored

Every decision stores the safety it saw (`decision.rerun_safe`). When the outputs were
not safe, it also stores what the attempt showed (`decision.rerun_evidence`, the codes
above, plus `not_started` and `listed_error`), whether that allowed the re-run or
refused it. A refused re-run stores why (`decision.rerun_refused`: `declared_unsafe` or
`not_declared_safe`), its reason starts with `re-run refused:`, says what was seen and
names the action the rule wanted, and its candidate is kept, marked not eligible. An
allowed one has the sentence in its reason (`... but <what was seen>: nothing was
written`). `make failures` shows the safety next to each failure and lists both kinds in
a second table. An existing ledger needs `make ops-db` or `remediator db-init` once more
(migration 08 adds the first two columns, 09 the third and `job_output.write_evidence`).

## Why `unknown` defaults to `allow`

Only the three commit-conflict writers are declared today: `escalate` would stop every
re-run of every other job, including the nine reproduction jobs that write nothing,
until each is declared. With `allow`, a job is protected from the moment someone
declares it `no`, and this counts the re-runs that went ahead undeclared:

```sql
SELECT count(*) FROM decision WHERE rerun_safe = 'unknown' AND action <> 'escalate';
```

## Run on the cluster

k3d on one machine, 2026-12-14, Spark 4.1.4 with adaptive execution.

- Declared `no`, `udf_oom_killed` (rule `adjust`) and a hung job (rule `retry`) were
  escalated as `declared_unsafe`; undeclared, the same jobs were re-run. That run was
  through Airflow, before the attempt's writes were read.
- With the writes read, two jobs declared `no` were played through the core's own calls
  (read the overrides, submit, record, judge) by a script, without Airflow.
  `jdbc_single_partition` ran out of memory in its scan, a stage before the write: it
  was judged `write_stage_not_started` 4s after it failed, re-run with the rule's
  adjustment and completed on the second attempt. `udf_oom_killed` dies in the stage
  that writes: `write_stage_started`, escalated as `declared_unsafe`.
- Read from failed jobs already on the cluster, without judging them: a commit-conflict
  writer that had committed before it lost gave `write_completed`, `driver_broadcast`
  (the driver dies collecting the broadcast table) `write_stage_not_started`, `skew_agg`
  `write_stage_started`.

These jobs end in Spark's `noop` sink or replace a partition; no appending job was run,
so no duplicate row was ever at stake. Not reproduced there: the "never started"
exceptions, an event log that was never closed, a file write, any `commit_check`, and
the Airflow path with this change. Unit tests cover them with hand-written REST answers.

## Limits

- Every re-run is of the whole job. The rules refuse it only for a job somebody declared
  `rerun_safe: "no"`; a job that is not listed is re-run as before unless
  `REMEDIATOR_RERUN_UNKNOWN=escalate`. The declaration is written by hand and nothing
  checks it against what the job does.
- Only a write through Spark's own writers is seen. A job that writes any other way has
  to be declared `write_evidence: "off"` ([above](#a-job-that-writes-outside-spark));
  nothing detects it. A job that is not declared and writes that way is read as having
  written nothing.
- Which stage is the write stage is told from stage ids, shuffle output and the stage
  names of Spark 4.1.4 with adaptive execution, as seen on one cluster. A writer whose
  executors do something to the target before its last stage (none of Spark's or
  Iceberg's is known to) would be read wrong. A write stage that launched a task counts
  as a write even if that task wrote nothing, so an OOM in the write stage itself is
  still escalated.
- Any command that completed counts as a write, `CREATE TABLE IF NOT EXISTS` included, and
  so does a `MERGE` from the moment it starts: a job that begins with one is never
  cleared by question 2.
- The History Server has to hold the attempt's closed event log
  (`spark.eventLog.enabled`); it is waited for up to `REMEDIATOR_HISTORY_WAIT_S` (20).
  A driver that was killed leaves an open log, and a job with more than 2000 queries is
  not read: both are "may have written". Nothing is read for a job that timed out, or
  under the task-log collectors.
- `commit_check` only runs a command somebody else wrote; none ships, and none was run
  against a real table. The command runs with the rights of the process that judges.
- A job with no outputs cannot be declared safe (safe means every listed output says
  `yes`). Under `REMEDIATOR_RERUN_UNKNOWN=escalate` it is now re-run when the attempt
  shows no write, and escalated otherwise: the seven reproduction jobs end in Spark's
  `noop` sink, which is a write in the plan. `REMEDIATOR_NO_WRITE_ERRORS` is one list
  for all jobs.
