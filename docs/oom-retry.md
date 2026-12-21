# One bigger retry after running out of memory

Off unless `REMEDIATOR_OOM_RETRY_MAX` is set to a memory size with a unit:

```sh
export REMEDIATOR_OOM_RETRY_MAX=8g
```

With it set, a run whose failure is a **confirmed** out-of-memory error gets at most one
retry with more memory. Every other rule and safety check still applies first: the
[re-run safety](rerun-safety.md) gate, the kill switch and budgets, the attempt cap and,
when a policy is in force, the judge.

To set up the verification a retry needs, see the
[quick start](verification.md#quick-start).

## When it retries

All of these must hold, otherwise a person takes the run:

| Condition | Held when |
|---|---|
| The cause is confirmed | the classification is not an exhausted heap, process or container (a result size limit or an unexplained exit does not count) |
| The setting is memory | only memory adjustments are covered; other rules are unchanged |
| The result can be checked | the failed attempt had no [output verification](verification.md) |
| Within the maximum | the retry needs more than `REMEDIATOR_OOM_RETRY_MAX`, more than the rule's own `ceiling` or `max_factor`, or more than a node can hold |
| First time | the run already had its one memory retry |

The value is the rule's next step (for the Spark heap: twice the memory). When the batch is
larger than any size verified to fit ([input size](classifier.md#measuring-the-input)), the
value is scaled in proportion to rows and rounded up to 256 MiB. That estimate assumes
memory grows with rows; verification, not the estimate, decides whether the run succeeded.
A model veto that came only from the unverified size is lifted; a veto the model would also
give without it stands.

Scaling needs more than the maximum: a count for this attempt, `REMEDIATOR_MODEL` set to
`shadow` or higher where the judgment runs, and a model trained on earlier verified
outcomes with `remediator model train` ([classifier.md](classifier.md#measuring-the-input)).
Without them the retry uses the rule's next step.

## After the retry

The retried attempt is verified as any other verified run. A verified result finishes the
run. A failure, a wrong or missing output or a check that cannot be made is held for a
person and is never reported as success. There is no second memory retry: the ledger keeps
one row per run (`oom_retry`, migration 31), so restarts and repeated judgments cannot give
another. Run `remediator db-init` before upgrading workers.

A job without verification keeps today's behaviour while the maximum is unset. With the
maximum set, its memory failures are held, because a bigger retry could not be checked.

## What is not covered

Tried with a real Spark 4.1 Standalone cluster on one machine (heap exhaustion in an
executor, an Iceberg output verified against independently computed rows). Kubernetes,
YARN, container (`SIGKILL`) kills, Python process memory and very large batches have not
been run for real. The scaled estimate is untested on real data.
