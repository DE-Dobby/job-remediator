# Kill switch and global budgets

The rules decide per failure. Nothing in them knows that two hundred DAGs failed at once, or
that this hour's re-runs already cost more than a person would approve. This page is about the
three things that stop the remediator's own re-run *whatever the rules say*:

| What | Scope | Set with |
|---|---|---|
| **Pause** (kill switch) | everything, one DAG, or one error type | `remediator pause` / `resume` |
| **Budgets** | re-runs per hour and per day (all DAGs, and per DAG); memory raised per hour | `REMEDIATOR_BUDGET_*` |
| **Trip** | many distinct jobs failing in a short window | `REMEDIATOR_TRIP_*` |

They only ever **stop** a re-run. They never start one and never loosen re-run safety
([rerun-safety.md](rerun-safety.md)): a decision that was already an escalation is left as it
is, and a decision recorded in observe mode is not touched.

What they stop is what the remediator would add: an extra attempt, a changed setting, a task
cleared by the side judge. A task that still has Airflow retries keeps them when a budget or
the trip is reached: hitting a limit says nothing about whether running that task again is
risky, and without the remediator Airflow would run it. A **pause** you set yourself does
stop them in `act` mode, for a failure whose re-run the rules wanted: you asked for it.
`REMEDIATOR_STRICT=on` makes budgets and the trip fail the task as well.

When one of them stops a re-run, the decision is stored as `escalate` with the reason in it
(so `remediator report`, the ledger and the notification all say why), no override is written
for the next try, and a person is told.

## Pause and resume

```sh
remediator pause --reason "object store outage"          # everywhere, until resumed
remediator pause --dag sales_daily --for 2h               # one DAG, ends by itself
remediator pause --error-type commit_conflict             # one kind of failure
remediator paused                                         # what is paused, and the limits
remediator resume                                         # the global pause
remediator resume --dag sales_daily
remediator resume --all
```

A pause is a row in the ledger (table `pause`). It is read at **every decision that would
re-run**, by every worker, so it takes effect at the next judgment without restarting Airflow
or any worker, and there is no cache to wait for. It is also read when the side judge is
about to re-run something that was decided earlier (a `retry_after` that waited), so a pause
set in between stops that re-run too.

While something is paused, a failure that would have been re-run is escalated instead:
the task fails, the reason says `paused (global): <your reason>`, and the failure is
notified like any escalation, one message per failure
([notify.md](notify.md)).

Pausing a scope that is already paused changes nothing. `--for` takes `90s`, `30m`, `12h` or
`2d`. A pause without `--for` stays until somebody resumes it.

Pausing does not stop what is already running, and it does not reach a task the policy does
not cover or only observes: those keep Airflow's own retries. A failure the rules would
have escalated anyway is not turned into anything else by a pause.

## Budgets

Counted from the ledger's decisions in the last hour and the last day. A limit of `0` means
no limit. Defaults are deliberately low: they exist to stop a storm, and a normal day stays
far below them. They are placeholders for your first week, not measured values; read
`remediator report` and set your own.

| Setting | Default | Meaning |
|---|---|---|
| `REMEDIATOR_BUDGET_RERUNS_PER_HOUR` | 30 | automatic re-runs (adjust, retry, retry_after), all DAGs |
| `REMEDIATOR_BUDGET_RERUNS_PER_DAY` | 200 | the same, per day |
| `REMEDIATOR_BUDGET_DAG_RERUNS_PER_HOUR` | 6 | the same for one DAG |
| `REMEDIATOR_BUDGET_DAG_RERUNS_PER_DAY` | 20 | the same for one DAG, per day |
| `REMEDIATOR_BUDGET_MEMORY_MB_PER_HOUR` | 65536 | memory raised by `adjust` decisions in an hour |

* The re-run that would be one past the limit is the one that is stopped.
* Observe-mode decisions and escalations do not count. Only the current environment's
  decisions count (`REMEDIATOR_ENV`).
* The memory budget sums, over every memory setting an `adjust` raised (`executor.memory`,
  `driver.memoryOverhead`, ...), the increase of that setting. It is the increase of the
  *setting*, not multiplied by the number of executors, so it is a floor for what the cluster
  is asked to hold.
* When a budget stops a re-run, **one** notification goes out per limit and window (the hour
  or the day it was hit in, for a DAG's limit per DAG), however many failures it stops.
  The failures themselves are all escalated in the ledger; `remediator report` lists them.
* Budgets are soft by the number of judgments running at the same moment: two workers that
  read the same count may both pass. A pause is exact.

## The trip

If `REMEDIATOR_TRIP_JOBS` distinct jobs have a failure stored within
`REMEDIATOR_TRIP_WINDOW_S` seconds (defaults 10 jobs, 300 s), the failures are probably not
ten problems but one: a catalog, a storage, a cluster. The remediator then pauses all
automatic re-runs by itself (a global pause, source `auto`) for `REMEDIATOR_TRIP_PAUSE_S`
(default 3600 s), escalates the failure that tripped it and every one after it, and sends one
`trip` notification. `remediator paused` shows it; `remediator resume` ends it early. When
the time is up it ends by itself. `REMEDIATOR_TRIP_JOBS=0` turns it off.

The trip is not the incident grouping of [ontology.md](ontology.md): that groups failures
that share a *resource* and raises one alert. The trip counts *jobs*, whatever they share, and
holds back the re-runs.

## Limits of this

* The budgets read decisions, not what Airflow or the cluster did with them: a re-run that was
  decided but never executed still counts.
* A scheduler's own retries (`retries=` on a task, outside the remediator) are not governed.
* All counts are for one ledger. Two deployments with separate ledgers have separate budgets.
