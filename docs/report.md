# `remediator report` and `remediator doctor`

Two commands that need nothing but the ledger (and, for `doctor`, whatever it is asked to
check): no psql, no `make`, no cluster.

## `remediator report --days N`

```sh
remediator report                    # the last 7 days
remediator report --days 1 --env production
remediator report --json             # the same numbers, for a script
```

| Section | Reads |
|---|---|
| failures judged | stored failures of attempts a scheduler named, and how many jobs they are in |
| decisions | re-run (`adjust`, `retry`, `retry_after`) or `escalate`, and which were only **observed** (`O`: nothing was done) |
| by error type | per type: failures, how many a rule re-runs, how many go to a person, how many were observed |
| blocks | failures a rule *would have re-run* that something stopped, with the reason: a job not declared re-run safe, a cap, a recurring failure, a judge's rejection, a [pause or a budget](safety-limits.md). Reasons are grouped with their numbers replaced by `N` |
| re-run success rate | of the re-runs whose result is known: succeeded / (succeeded + failed the same way + failed another way) |
| jobs without declared outputs | jobs that failed in the window and have no valid declared output (`config/job_outputs.yaml`): the remediator re-runs none of them itself. The list to work through before switching to `act` |
| in force | kept overrides (settings the remediator changed and verified), active and recently ended pauses, and re-run claims that never finished ([rerun-guarantee.md](rerun-guarantee.md)) |

What it does not know:

* **Re-run success is only known where the remediator watches the attempt end.** For a Spark
  job run through `RemediatedSparkJob`, the next attempt's result closes the outcome. For a
  plain task judged by the cluster policy nothing reports how the re-run ended, so those stay
  "not known yet" until their observation window passes
  (`REMEDIATOR_OBSERVE_WINDOW_S`; `remediator outcomes` closes them as unobserved). Read such
  a task's result from Airflow.
* The report counts decisions, not whether they were *right*. `remediator label` records a
  person's verdict; nothing here aggregates it yet.
* Observed decisions (`O`) are what a rule would have done, not what happened.

## `remediator doctor`

Prints one line per check, `ok`, `warn` or `FAIL`, and the fix under every line that is not
`ok`. It exits 1 if anything is `FAIL`. It changes nothing: the one write-capable call it makes
is a dry run of Airflow's clear-task endpoint.

| Check | `FAIL` when | `warn` when |
|---|---|---|
| ledger connection | the database cannot be reached or the credentials are not set | |
| ledger migrations | a file of this version's `infra/sql` was never applied (`remediator db-init` fixes it) | the schema is there but its versions were not recorded (made by an older version: `db-init` records them) |
| history server | | `REMEDIATOR_HISTORY_URL` does not answer (Spark jobs only) |
| airflow | the installed Airflow has no retry policy (older than 3.3) | Airflow is not installed where `doctor` runs |
| airflow api | the credentials are refused; or no URL while something needs it (`async`, managed retry, logs over the API) | |
| airflow clear permission | something needs it (the same list) and the account may not clear task instances | the same, when nothing needs it |
| policy | `REMEDIATOR_POLICY` is `off`, or a word that is not a mode | |
| policy scope | no DAG the API lists is covered (needs a tag or `REMEDIATOR_POLICY_INCLUDE`) | the DAGs cannot be listed (no API) |
| task logs | the set log directory does not exist, or is empty while Airflow's has logs | no task log yet |
| declared outputs | | no job is tagged or declared safe: the remediator adds no attempt and changes no setting |
| side judge | queued failures have waited over 10 minutes: `judge-pending --loop` is not running | |
| pause | a pause you set is active | the mass-failure trip is active |
| notifications | | the log is the only channel |
| re-run safety | | `REMEDIATOR_RERUN_UNKNOWN=allow` is set |
