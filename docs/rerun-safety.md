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

This is read from the failed attempt, not from the error type:

- the driver pod never started (still Pending: an image that cannot be pulled, a pod
  that cannot be scheduled);
- no driver pod and no Spark application exist at all (the submit was refused, as
  `quota_exceeded` at submission is);
- the Airflow task runner never started the task body (`scheduler_api_unreachable`).

Such a failure is re-run whatever the declaration, and the decision's reason says so. A
driver that ran, however briefly, is taken as having possibly written.

`commit_conflict` is not on that list. Iceberg's `CommitFailedException` says the commit
that failed did not land, not that the attempt made no earlier commit (the reproduction
writers commit repeatedly). If your jobs commit once, say so:
`REMEDIATOR_NO_WRITE_ERRORS=commit_conflict` (comma separated, empty by default) takes
the listed error types as write-free for every job.

## What is stored

Every decision stores the safety it saw (`decision.rerun_safe`). A refused re-run also
stores why (`decision.rerun_refused`: `declared_unsafe` or `not_declared_safe`), its
reason starts with `re-run refused:` and names the action the rule wanted, and its
candidate is kept, marked not eligible. `make failures` shows the safety next to each
failure and lists the refused re-runs in a second table. An existing ledger needs
`make ops-db` once more (migration 08 adds the two columns).

## Why `unknown` defaults to `allow`

Only the three commit-conflict writers are declared today: `escalate` would stop every
re-run of every other job, including the nine reproduction jobs that write nothing,
until each is declared. With `allow`, a job is protected from the moment someone
declares it `no`, and this counts the re-runs that went ahead undeclared:

```sql
SELECT count(*) FROM decision WHERE rerun_safe = 'unknown' AND action <> 'escalate';
```

## Run on the cluster

k3d on one machine, 2026-12-14. Declared `no`, `udf_oom_killed` (rule `adjust`) and a
hung job (rule `retry`) were escalated as `declared_unsafe`; undeclared, the same jobs
were re-run. The "cannot have written" exceptions were not reproduced there; unit tests
cover them.

## Limits

- Every re-run is of the whole job. The rules refuse it only for a job somebody declared
  `rerun_safe: "no"`; a job that is not listed is re-run as before unless
  `REMEDIATOR_RERUN_UNKNOWN=escalate`. The declaration is written by hand and nothing
  checks it against what the job does.
- "The attempt wrote nothing" is only known when the attempt never started. A job that
  started and failed before its first write (an OOM in the read stage, a missing source)
  is treated as if it had written, so a `no` job is escalated more often than strictly
  needed. An output's `commit_check` is stored and never used. The Kubernetes check
  reads the driver pod's phase and the SparkApplication's application id as the
  hand-written fixtures have them; for a task log it is the task runner's "could not
  reach the Execution API" record only.
- A job with no outputs cannot be declared safe (safe means every listed output says
  `yes`), so under `REMEDIATOR_RERUN_UNKNOWN=escalate` a job that writes nothing is
  escalated too. `REMEDIATOR_NO_WRITE_ERRORS` is one list for all jobs, although whether
  an error type is write-free depends on the job.
