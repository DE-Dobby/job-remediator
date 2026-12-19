# One re-run per failed attempt

A re-run writes again. Declaring a job re-run safe ([rerun-safety.md](rerun-safety.md))
says one more run is harmless; it does not say two are. This page is about the guarantee that
a failed attempt is re-run **at most once**, whatever else is going on.

## What can make it twice

| Situation | Without a guard |
|---|---|
| A person clears the task by hand before the side judge does | the side judge clears it again: a second run, possibly while the first is still running |
| The first re-run failed again, and a stale decision for try 1 is applied to try 2's failure | try 2 is cleared on the strength of a decision made for try 1 |
| A worker clears the task and dies before it writes that down; the queue row is taken again | cleared twice |
| Two side judges (or the retry policy in sync mode and a side judge) take the same failure | cleared twice |
| The scheduler could not be reached; the call is repeated | possibly cleared twice, possibly once |

## The two checks

Both run right before the re-run is made, not when it was decided: a decision can wait
(`retry_after`), and a queue row can be picked up again after a crash.

1. **The scheduler still agrees** (side judge, Airflow). The task instance is read from
   Airflow's API: it must be `failed`, and on the **try number the decision was made for**.
   A task somebody cleared (`queued`, `running`, `scheduled`) or one that failed again on a
   later try is left alone, and the queue row says why.
2. **Nobody else claimed it** (both paths). The ledger holds one `rerun_claim` row per
   decision and per `(run, try, generation)`
   ([infra/sql/22-ops-migrate-rerun-claim.sql](../infra/sql/22-ops-migrate-rerun-claim.sql));
   the first `INSERT` wins and every other caller gets a violation and does not re-run. In sync
   mode the retry policy claims before it answers `retry`, so a second evaluation of the same
   failure, or a side judge that took it, fails the task instead of retrying it again.

A claim is written down as `done` when Airflow cleared the task, `refused` when it answered
that there was nothing to clear, and `retry` when the scheduler could not be reached before
anything happened. Only a `retry` claim may be taken again, and only by the same decision.

## What is left to a person

* A worker that died **between claiming and clearing** leaves the claim `claimed`. The
  re-run is not repeated, because it cannot be known whether it happened: the task stays failed
  and a person clears it. `remediator report` lists such claims.
* In sync mode, Airflow itself starts the next try after the policy answers `retry`. The
  claim guards the policy's answer; Airflow's own handling of a worker that dies in between
  (its zombie detection and the task's own `retries`) is Airflow's.
* The check and the clear are two calls. A task that fails again in the milliseconds between
  them is cleared on the old decision. Airflow's `only_failed` keeps a task that is running
  from being cleared, so the window is a failure of the new try inside it.

## Why `generation` stays 0

`generation` was meant to separate attempts of a run that was cleared and started again, if
the scheduler restarted its try numbers. Airflow 3 does not: try numbers keep counting after
a clear, so `(run, try number)` already names one attempt, and the guard above compares that
number with Airflow's. Setting `generation` from Airflow's DAG-run `clear_number` was tried on
paper and rejected: the previous-attempt lookups (step-wise overrides, the as-is retry count)
match on `generation`, so a cleared run would lose its history exactly when it matters.

## Tests

`tests/test_rerun_race_db.py` runs separate processes against a real Postgres and a fake of
Airflow's API that counts clears: six workers racing for one failure (also with a scheduler
that keeps answering "failed, try 1" after the clear, so only the ledger stops them), a
manual clear before the race, a restarted worker, the retry policy and the side judge both
asking, a scheduler that is down. In every case the number of clears is at most one.
