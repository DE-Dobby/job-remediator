# Upgrading

There is no release yet, so "upgrading" means moving a checkout (or an installed commit) to
a newer commit and bringing the ledger database along.

## Steps

1. **Back up the ledger.** `pg_dump` of the `ops` database. Migrations only add, but a
   backup is cheap.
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
5. Restart anything long-lived that imports `remediator` (the side judge worker). The
   Airflow policy and adapters read the ledger on each decision, but a restarted
   scheduler is the simple way to pick up new code.

There is no downgrade. Running older code against a newer ledger has not been tested;
the migrations only add tables, columns and constraints, but do not rely on it.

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
| 20 `migrate-notify-promotion` | notifications and the judge promotion path |
| 21 `migrate-pause-budget` | pauses (kill switch) and budget indexes |
| 22 `migrate-rerun-claim` | one claim per re-run of a failed attempt |
| 23 `migrate-schema-version` | which migration files were applied |

There is no file 19 in this history. An earlier draft of the notification migration used
that number and was renamed to 20 so the number could stay free for a parallel branch.
Because every file is idempotent, a database that already ran the old file only needs
`remediator db-init`.

## Adding a migration

- Number it above the highest existing file and name it `NN-ops-migrate-<topic>.sql`.
- Make it additive and safe to run again (`IF NOT EXISTS`, guarded `ALTER`).
- If two branches add the same number, the later one to merge renumbers its file; nothing
  else refers to the number, because `db-init` takes the files in file-name order.
- Tests read the list of files from the directory, so they need no edit.
