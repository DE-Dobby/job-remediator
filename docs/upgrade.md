# Upgrading

These steps cover the PostgreSQL ledger used by the Airflow and Spark
integrations. The [Batch API](batch.md) uses separate local SQLite files.

## Steps

1. **Back up the ledger.** `pg_dump` of the `ops` database. Some migrations update shipped rules.
2. Install the new code (`pip install .` from the checkout).
3. Apply the migrations:

   ```bash
   remediator db-init
   ```

   It runs every file in `infra/sql` in order, in one transaction, under an advisory lock
   (two runs at the same time wait for each other). Every file is safe to run again, so
   running it on an up-to-date database changes nothing.
4. Check the result:

   ```bash
   remediator doctor
   ```

   It lists the migration files this database has not had applied.
5. Review [external writes](review.md) and [verified loads](verification.md).
   Earlier declarations default to unknown external effects. Named Spark
   submissions require a reachable ledger.
6. Recheck old resolutions. The ledger recomputes retry links using only
   the same run and generation. A reviewer must [confirm each repair](classifier.md#record-a-repair)
   before it supplies a verified example. Retrain older classifier files in
   shadow and [replay the policy](judges.md#the-promotion-check) with fresh
   scores. A stale approval leaves the rule in charge.
7. Restart anything long-lived that imports `remediator` (the side judge worker). The
   Airflow policy and adapters read the ledger on each decision, but a restarted
   scheduler is the simple way to pick up new code.

Since migration 33 a failure is left to the task's own Airflow retries unless there is
evidence against running it again ([when Airflow decides](airflow.md#when-airflow-decides)).
To keep failing such tasks as before, set `REMEDIATOR_STRICT=on` where Airflow runs before
restarting. A copy of `airflow_local_settings.py` made for an earlier version keeps working
and is no longer needed.

There is no downgrade. Running older code against a newer ledger has not been tested;
keep a backup for rollback.

## Migrations

| File | Adds |
|---|---|
| 01 `ops-schema` | the ledger: failures, error types, rules, decisions |
| 02 `ops-seed` | the shipped error types and rules (only those that are absent are inserted) |
| 03 `migrate-seams` | seams for adapters (scheduler, job name) |
| 04 `migrate-actions` | rule actions (adjust, retry, escalate) |
| 05 `migrate-ontology` | the ontology tables |
| 06 `migrate-resource-incidents` | incidents keyed by the resource a failure points at |
| 07 `migrate-recurrence` | a failure that recurs across runs |
| 08 `migrate-rerun-safety` | re-run safety on the rule path |
| 09 `migrate-rerun-evidence` | what a failed attempt showed about its write |
| 10 `migrate-relative-steps` | relative steps, original value of a changed setting |
| 11 `migrate-judge-queue` | the queue for the side judge |
| 12 `migrate-advice` | advice for a person on an escalated failure |
| 13 `migrate-model` | the small classifier |
| 14 `migrate-graph` | the knowledge graph views |
| 15 `migrate-llm-judge` | a local language model as a judge |
| 16 `migrate-conservative-rules` | two shipped defaults made more conservative (only if still unchanged) |
| 17 `migrate-exception-fixes` | exception to fix, in the graph |
| 18 `migrate-learning` | new errors and how they were resolved |
| 19 `migrate-fall-through` | rule fallback and priority changes |
| 20 `migrate-notify-promotion` | notifications and the judge promotion path |
| 21 `migrate-pause-budget` | pauses (kill switch) and budget indexes |
| 22 `migrate-rerun-claim` | one claim per re-run of a failed attempt |
| 23 `migrate-schema-version` | which migration files were applied |
| 24 `migrate-result-size-hot-key` | result size and skew priorities, doubled heap steps |
| 26 `migrate-review` | external write declarations, review actions and dispatch audit |
| 27 `migrate-verification` | attempt evidence and one initial reservation per verified table UUID |
| 28 `migrate-atomic-batch` | optional PostgreSQL batch table with unique business and request keys |
| 29 `migrate-resolution` | link a resolution to a specific retry and record its independent review |
| 30 `migrate-feedback` | match reviewed actions to candidates and date outcome feedback |
| 31 `migrate-oom-retry` | the one memory retry after an out-of-memory failure |
| 32 `migrate-declared-verify` | output verification declared once per task |
| 33 `migrate-airflow-decides` | a decision left to Airflow's retries and the rule's wait; a job marked safe in its DAG |
| 34 `migrate-recovery` | tasks kept alive past their retries, and downstream restarts ([late-recovery.md](late-recovery.md)) |
| 35 `migrate-summary` | what each daily summary covered ([daily-summary.md](daily-summary.md)) |

File 25 is unused. Earlier branches used 19 for notifications and 20 for result size.
Run `remediator db-init` even on those databases. It replays migrations by full
filename before seeding missing rules and keeps existing migration records.

## Adding a migration

- Number it above the highest existing file and name it `NN-ops-migrate-<topic>.sql`.
- Make it additive and safe to run again (`IF NOT EXISTS`, guarded `ALTER`).
- If two branches add the same number, the later one to merge renumbers its file; nothing
  else refers to the number, because `db-init` takes the files in file-name order.
- Tests read the list of files from the directory, so they need no edit.
