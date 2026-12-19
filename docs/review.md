# Review a failure and request one retry

Run `remediator db-init` before upgrading workers. Migration 26 adds output scope,
decision snapshots, review actions and dispatch audit records. Older declarations load
with unknown external effects. Old decisions lack a snapshot and cannot authorize a new
dispatch. Existing notification formats remain unchanged with review disabled.

## Declare the whole write scope

Review every task, including hooks, Python clients, UDFs, callbacks and API calls.
Set `external_writes` once per job. Use `none` only when all writes are visible to Spark,
`idempotent` when every other effect is safe to repeat with the same operation key,
`unsafe` for non-repeatable effects and `unknown` when uncertain. Omission means
`unknown`. List each known target, including effects outside Spark. For example,

```yaml
jobs:
  - scheduler: airflow:local
    workflow_id: daily
    task_id: publish
    external_writes: unsafe
    outputs:
      - kind: jdbc_table
        identifier: reporting.events
        write_mode: append
        rerun_safe: "no"
        write_evidence: "off"
```

To start from an uncompressed Spark event log (JSON lines) or plain physical plan, run

```sh
remediator draft-outputs events.jsonl --scheduler airflow:local --workflow daily --task publish
```

The command writes YAML to stdout. It records line numbers and recognized plan nodes,
flags unresolved writes and leaves conflicting modes unknown. It can miss targets and
cannot see arbitrary client calls. Never redirect it onto your declarations. The loader
rejects a draft with `review_required: true`. After review, merge the job into the
complete file, remove the review marker and load with `remediator declare-outputs FILE`.
This command closes every omitted declaration.

## Enable confirmations

1. Give the worker and the review process the same ledger, scheduler, environment,
   budgets, collector, commit checks and access to the attempt logs. Configure
   `REMEDIATOR_AIRFLOW_API_URL` and API credentials. Workers need task read access.
   The side judge and review server need permission to clear failed tasks.
2. Configure [Slack or a webhook](notify.md). Set `REMEDIATOR_REVIEW_URL` on senders
   and server to the dedicated HTTPS origin without a path. Set
   `REMEDIATOR_REVIEW_ACTORS` on the **server only** to a JSON object mapping each
   allowed reviewer name to a distinct random key of 24 or more characters. Inject it
   through your secret manager. Never include keys in alerts.
3. Run `remediator review-server --port 8799` behind a trusted TLS proxy on the same
   host. Preserve Origin, restrict access, rate-limit submissions, set request timeouts
   and disable URL and body logging. The listener binds to 127.0.0.1. Local tests may
   set the URL to `http://127.0.0.1:8799`.
4. Open an individual failure's button, verify the decision, DAG, task, run, map index
   and try, and submit the form with your reviewer name and key. Slack uses URL buttons.
   Generic webhooks receive an optional `actions` map. Link previews and GET requests
   have no effect. Grouped incidents and test messages have no actions.

The server accepts one approval and one feedback choice per decision, within 15 minutes
of judgment. Feedback records whether the decision was appropriate. It cannot launch
work or change policies. Approval consumes its slot even if the fresh check refuses.
A request made before a retry delay elapses is refused. Review the result in Airflow.
A clear, vote or approval never changes Airflow to success or proves recovery.

## What runs before dispatch

The ledger serializes rechecks, output synchronization and claims. The guard reads the
failed unit again, verifies the scheduler try and decision identity, compares output
revisions and runs configured commit checks. A known completed write, missing evidence,
failed lookup, changed declaration or undeclared observed target blocks dispatch. A
negative snapshot cannot rule out a late commit. Time alone never releases a hold.
Allowable evidence is a verified unstarted task, a pre-write Spark failure with
`external_writes: none` and plan evidence enabled, or a reviewed nonempty set of
idempotent effects. The governor rechecks pauses and budgets. The side judge and approvals
clear only the failed task. A failed clear with uncertain outcome consumes its claim.

The acting cluster policy and RemediatedSparkJob install a pre-execution check after
scheduler delays. When attaching a retry policy manually, also pass
`pre_execute=before_retry` from `remediator.adapters.airflow` or call it first in your
existing hook. Without this hook, the last check is at the retry response or clear.
Airflow exposes separate read and clear requests. Independent manual clears cannot be
serialized by the ledger. Avoid simultaneous manual intervention.

```sql
SELECT decision_id, purpose, actor, used_at, result FROM review_action WHERE used_at IS NOT NULL;
SELECT decision_id, checked_at, via, allowed, detail FROM dispatch_audit ORDER BY checked_at;
SELECT decision_id, state, detail FROM rerun_claim;
```
