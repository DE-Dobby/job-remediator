# Advice on escalation

When a failure is escalated, or classified `unknown`, a person has to look at it. The
remediator can ask a language model for a short summary of the likely cause and a next
step, and hand it to that person. It is a suggestion only: no rule reads it, no setting
is changed because of it, and a call that fails or times out changes nothing.

It is off by default.

## Enable it

Any OpenAI-compatible chat endpoint (`POST {base}/chat/completions`): a local Ollama, vLLM,
or a hosted provider.

```sh
export REMEDIATOR_ADVICE=on
export REMEDIATOR_ADVICE_URL=http://localhost:11434/v1     # Ollama
export REMEDIATOR_ADVICE_MODEL=llama3.2
export REMEDIATOR_ADVICE_API_KEY=...                       # only if the endpoint wants one
```

| Setting | Default | |
|---|---|---|
| `REMEDIATOR_ADVICE` | `off` | only the exact word `on` asks |
| `REMEDIATOR_ADVICE_URL` | | the endpoint's base URL; without it nothing is asked |
| `REMEDIATOR_ADVICE_MODEL` | | the model name the endpoint knows; without it nothing is asked |
| `REMEDIATOR_ADVICE_API_KEY` | | sent as a bearer token; read from the process environment only, never from `.env` |
| `REMEDIATOR_ADVICE_TIMEOUT_S` | 10 | one call; in the synchronous mode the failed task waits for it |
| `REMEDIATOR_ADVICE_MAX_CHARS` | 3000 | the most characters of evidence sent |

## Where it shows

- `decision.advice` in the ledger: `{"model", "text", "sent"}`, `sent` being exactly what
  was sent. The decision's own `reason` is left as the rule wrote it.
- The reason the scheduler is given: the decision's reason, then
  `Advice (a suggestion, not acted on): ...`. In Airflow that is the reason the task is
  failed with, in the task log; the remediator's log has an `advice` line too.
- Judging the same failure again returns the stored advice; the model is asked once.

## What is sent

One JSON object, and nothing else:

| Field | From |
|---|---|
| `job_type` | `spark` or `airflow_task` |
| `error_code`, `failure_mode` | the classification |
| `error_class`, `error_text` | the exception the job died with (at most 200 and 600 characters) |
| `decision` | the decision's reason (at most 300 characters) |
| `log_lines` | the last 6 lines of the stored error excerpt (at most 240 characters each) |

Every value is passed through a redaction first: credentials in URLs, `key=value` and
`key: value` pairs whose key names a password, secret, token, key, credential or session,
bearer and basic tokens, JWTs, cloud access key ids, long runs of letters and digits
(keys, hashes, session ids), e-mail addresses and IP addresses. Log lines are dropped
from the oldest until the whole object fits `REMEDIATOR_ADVICE_MAX_CHARS`.

Not sent: the job, DAG, run or task name, pod and namespace names, the job's
configuration, the data, and anything from the ledger. The redaction is by pattern; a
secret in a form it does not know (a password in free text) is sent as it is. Point it
at an endpoint you would let read your driver logs, a local one if in doubt.

The code is [`remediator/advice.py`](../remediator/advice.py). The tests talk to a fake
endpoint on 127.0.0.1 only. On the cluster (2026-12-14) it was run against such a fake
endpoint, never a model: the two escalations of the asynchronous run each sent one
request with the fields above (an executor's IP and a value from the data that failed a
cast came out masked), and the answer reached the ledger and the side judge's log.
