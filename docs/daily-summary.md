# Daily summary

One message a day instead of a scroll of alerts:

```
3 failed, 2 recovered, 1 needs you
2026-03-01 08:00 to 2026-03-02 08:00 UTC; 1 of the recovered by the tool
- NEEDS YOU | exports.write (scheduled__…) | access to a file was refused | tool stopped the retries: … | http://airflow/…
- recovered | sales.extract (scheduled__…) | a database did not accept the connection | tool kept it alive past its retries, 4 late run(s); … | http://airflow/…
- recovered | sales.fx_rates (scheduled__…) | a service answered with a server error (HTTP 5xx) | Airflow's own retries; tool did nothing | http://airflow/…
```

## Turn it on

The message goes over the [notification channels](notify.md): always the log, plus Slack or
a webhook when `REMEDIATOR_NOTIFY` names them. Add one file to the DAGs folder, with the
time to send:

```python
# dags/remediator_summary.py
from remediator.adapters.airflow_summary import summary_dag   # an Airflow DAG
summary_dag("08:00", timezone="Europe/Berlin")               # default: UTC
```

Run `remediator db-init` once (migration 35). The notification settings and
`REMEDIATOR_DB_DSN` have to be set where the workers run. No Airflow API account and no
extra process are needed: the DAG `remediator_summary` runs on your scheduler and asks
Airflow for task states through the task's own connection.

`remediator summary` sends it by hand, or from cron; it reads task states over
[Airflow's API](airflow.md#reading-the-log-over-the-rest-api) and says `unknown` without it.

## What is in it

- Every task instance the remediator saw fail since the last summary (the first one looks
  back 24 hours), so only [covered tasks](airflow.md#which-tasks). Nothing failed: nothing
  is sent.
- **recovered**: the task instance is in state `success` now.
- **NEEDS YOU**: it is `failed`. These come first.
- **still running**: it is running, waiting for a retry or kept alive by
  [late recovery](late-recovery.md). It is listed again in the next summary.
- **state unknown**: Airflow could not be asked, or has no such task instance any more.
  Listed again, not guessed.
- What was done: the tool's part (kept it alive, changed a setting, cleared it, stopped
  its retries, started downstream tasks again) is told apart from Airflow's own retries.
  "Recovered by the tool" counts only lines where the tool acted; a longer wait before
  Airflow's retry is not counted.

## When something is down

The sending is tracked per channel in the ledger (table `summary`).

- A channel that does not take the message fails the task, which tries five more times,
  ten minutes apart. What is still undelivered is part of the next day's message.
- Airflow down at the time: the run happens when it is back, and covers everything since
  the last message.
- The ledger down: the task fails; the next one covers the same period.
- A period is claimed before it is sent, so two senders do not both send it. The one case
  that can send twice: the sender dies after the channel took the message and before the
  ledger recorded it.

Nothing tells you that no summary came. Put Airflow's own alert on the
`remediator_summary` DAG if that matters.
