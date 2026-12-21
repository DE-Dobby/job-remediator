# Telling a person

`escalate` ends a failure's automatic handling: the task fails and somebody has to look. Until
a person looks, nothing says so. This page is about the message that does: what triggers it,
the channels, what a message holds, and what the remediator promises about it. The code is
`remediator/notify.py`; the calls are in `core.judge`.

For one message a day instead, see the [daily summary](daily-summary.md).

## When a message is sent

| Event (`kind`) | When | Once per |
|---|---|---|
| `escalate` | a decision hands a failure to a person: the rule escalates, a cap is reached, the failure recurs, or a judge in `suggest`/`auto` rejected the re-run ([judges.md](judges.md#promoting-a-judge-shadow-suggest-auto)) | failure |
| `held` | a re-run was refused because the job's outputs are not declared safe to write twice ([rerun-safety.md](rerun-safety.md)) | failure |
| `budget` | a re-run budget was used up ([safety-limits.md](safety-limits.md)); the failures it stops are escalated | limit and window (hour or day) |
| `trip` | many distinct jobs failed at once and the remediator paused its automatic re-runs ([safety-limits.md](safety-limits.md)) | pause |
| `incident` | the first failure of a suspected incident ([ontology.md](ontology.md)) that alerts, and any escalation inside an incident | incident |

A failure stopped by a **pause** is an ordinary `escalate`, with the pause's reason in it.

A failure that belongs to an incident is told as the incident's message, so a hundred jobs
failing on one catalog outage are one message plus the ones before the incident formed. A
failure the job type says has no alert of its own (`upstream_failure_reported`, which only
repeats what another task reported) tells nobody unless it is in an incident. A decision
that re-runs (`retry`, `retry_after`, `adjust`) tells nobody, and neither do `observe`
and a failure that could not be judged (no run id, cluster not reachable): the scheduler's
own alerting is all there is for those.

The log line `ALERT incident ...` that the remediator always wrote is the **log** channel's
message for an incident. It is always on.

## Channels

| `REMEDIATOR_NOTIFY` | |
|---|---|
| (unset) | the log channel only: a line through the process's log (the task log under Airflow) |
| `slack` | also a Slack incoming webhook |
| `webhook` | also a generic JSON POST |
| `slack,webhook` | both; a channel that fails does not stop the other |

| Setting | Default | |
|---|---|---|
| `REMEDIATOR_NOTIFY_SLACK_URL` | | the Slack incoming-webhook URL |
| `REMEDIATOR_NOTIFY_WEBHOOK_URL` | | where the JSON goes |
| `REMEDIATOR_NOTIFY_WEBHOOK_SECRET` | | when set, the body is signed (below) |
| `REMEDIATOR_NOTIFY_AIRFLOW_URL` | the Airflow API URL without `/api/v<N>` | base URL of the Airflow UI, for the link |
| `REMEDIATOR_NOTIFY_TIMEOUT_S` | `5` | one request; in the synchronous judge mode the failed task waits for it |
| `REMEDIATOR_NOTIFY_MAX_PER_HOUR` | `30` | messages one channel may send per hour; `0` is no limit |

The two URLs and the secret are read from the **process environment only**, never from `.env`
or a file of this repository: a Slack webhook URL is a credential. Put them in the
secret store of whatever runs the worker. (`REMEDIATOR_NOTIFY` itself may be in `.env`.) A
channel named without its URL is recorded as `failed: ... is not set`. A word that is not a
channel is ignored.

### Slack

A plain mrkdwn message: the job, DAG, task, run and try; the error type and failure mode;
why it was not re-run (the decision's reason); up to six lines of what was seen; a model's
suggested cause when [advice](advice.md) is on; the next step; and a link to the task's
page in the Airflow 3 UI (`<base>/dags/<dag>/runs/<run>/tasks/<task>`) when the base URL is
known and the scheduler is Airflow. The ids of the failure and decision close it. `&`, `<`
and `>` are escaped, so a log line cannot become a mention or a link.

### Generic webhook

`POST` with `Content-Type: application/json` and `X-Remediator-Event: <kind>`:

```json
{"schema": 1, "event": "escalate", "key": "failure:42", "sent_at": "2026-12-19T03:00:00+00:00",
 "title": "orders_dag/load: heap (needs a person)", "job": "orders", "dag": "orders_dag",
 "task": "load", "run": "scheduled__2026-12-19", "attempt": 3, "error_type": "heap",
 "failure_mode": "generic_heap", "action": "escalate",
 "why": "reached the maximum of 3 attempts", "evidence": ["..."], "advice": null,
 "next_step": "Look at the task log, ...", "link": "https://airflow.example/dags/...",
 "failure_id": 42, "decision_id": 57, "incident_id": null, "members": null}
```

With `REMEDIATOR_NOTIFY_WEBHOOK_SECRET` the request also has
`X-Remediator-Signature: sha256=<hex>`, the HMAC-SHA256 of the raw body with the secret as
the key. A receiver recomputes it over the bytes it got:

```python
import hashlib, hmac
ok = hmac.compare_digest(header, "sha256=" + hmac.new(secret, body, hashlib.sha256).hexdigest())
```

Any 2xx is delivery. Anything else, a refused connection or a timeout is a failed attempt.

## What the remediator promises

- **One message per failure and one per incident, per channel.** Before sending, the
  `notification` table is asked whether a `sent` row for that key and channel exists; a
  second judgment of the same failure, another worker, or a restart finds it and sends
  nothing (`suppressed`). A partial unique index makes two workers racing end in one row.
- **A storm is cut off.** More than `REMEDIATOR_NOTIFY_MAX_PER_HOUR` sent messages on a
  channel in the last hour: the message is recorded as `rate_limited` and not sent. The log
  channel is never limited.
- **A notifier never changes a decision and never fails a judgment.** It runs after the
  decision is stored; every error in it, including the ledger being unreadable, is caught
  and logged. A channel that is down means a message not sent, never a re-run made or
  refused differently.
- **Every attempt is a row in `notification`** (kind, channel, key, status `sent`, `failed`,
  `suppressed` or `rate_limited`, a short detail such as `HTTP 500`, the failure, decision
  and incident). The detail never holds a URL.
- **Secrets are masked.** The reason, the evidence and the advice go through
  `remediator/redact.py` before they are logged, stored or sent. Names of the job, DAG, task
  and run are sent as they are: a person has to find them.

## Trying it

```sh
export REMEDIATOR_NOTIFY=slack,webhook
export REMEDIATOR_NOTIFY_SLACK_URL='https://hooks.slack.com/services/...'
export REMEDIATOR_NOTIFY_WEBHOOK_URL='https://example.org/hooks/remediator'
export REMEDIATOR_NOTIFY_WEBHOOK_SECRET='...'
remediator notify test                    # every configured channel
remediator notify test --channel slack    # one channel, configured or not
```

It sends a message of kind `test` and prints what each channel answered
(`slack     sent: HTTP 200`); the exit code is 1 when one failed. It needs no ledger and writes
none. To see the real thing, make a task escalate (`faults/` has jobs that do) and read
`SELECT kind, channel, status, detail FROM notification ORDER BY 1 DESC`.

## Limits

- A failed message is recorded and not tried again by itself. The next judgment of the same
  failure would, but a failure is judged once.
- In the synchronous judge mode the send happens inside the failed task: each channel can
  add up to `REMEDIATOR_NOTIFY_TIMEOUT_S` to it. `REMEDIATOR_JUDGE_MODE=async` moves it to
  the side judge.
- Slack gets one message and no buttons; replies and acknowledgements are not read. There is
  no e-mail, PagerDuty or Teams channel, and no escalation of a message nobody answered.
- The link is the Airflow 3 task page. It is built from the names, not read from Airflow,
  and not checked.
- Tested against a local fake server for both channels; never against a real Slack
  workspace.
