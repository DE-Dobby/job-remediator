# Jev in shadow mode

By default. A policy can let its score act in `suggest` (it can only escalate) or `auto`
([judges.md](judges.md#promoting-a-judge-shadow-suggest-auto)); this page is about the
scoring itself.

(A local language model can score the same candidates in the same way, next to Jev:
[judges.md](judges.md).)

Jev (typesafe.ai) is a model that scores a candidate answer to a failure: "will the next
attempt complete?". The rules still decide. The score is stored with the model, prompt
and policy version, and nothing reads it. No threshold is set and nothing Jev says is
acted on.

## What is scored

The candidates are the rule's answer and, for an as-is re-run, one delay the rule allows
(`remediation_rules.allowed_delays`). Jev scores each eligible one. A re-run refused as
unsafe keeps its candidate, marked not eligible; `hang_stuck_commit` has no candidate.

It is on only when `JEV_API_KEY` is set in the worker's environment (never read from
`.env`). The `observe` command and the cluster policy's `observe` mode call no model.

## What is sent

What is sent comes from an allow-list:

- the error type;
- signal keys from a fixed vocabulary;
- the numbers behind the classification, as ranges;
- the candidate's own knob;
- what the same action did before (for this job, for other jobs with this error, in
  this run) as a count in words.

With the graph on (`REMEDIATOR_GRAPH`, [ontology.md](ontology.md), 8.1) the state also has a
`graph` part, categories and counts only: how many other writers of the table lost a commit
just before, the state of the upstream job, which kinds of shared resource are failing for
other jobs, how many failures look alike and what the same change led to after them. Such a
state is stored under the prompt version `v2-graph`, apart from `v2`; it was not tuned on the
evaluation set below.

No log text, other configuration value or name of a job, table, pod or host is sent. A
slow, failing or malformed answer is stored as such.

A failure waits for up to two Jev calls (`REMEDIATOR_JEV_TIMEOUT_S`, default 3s each)
before the retry decision is returned.

## How well it scores

Its scores were compared with outcomes on a small set only: 73 labeled pairs from the
owner's ledger (42 ran, 31 are labeled from other runs of the same job), all from the
ten reproduction jobs that fail (none from the two that hang).

- On the jobs held out from choosing the prompt the AUC was 0.89 (0.83 on the pairs that
  ran).
- In one cluster run after that, the 8 re-runs that completed scored 0.64 on average and
  the 4 that failed 0.27.
- Most of the separation comes from the track record: a change with no record scores
  near the middle, and the commit-conflict delays are not told apart.

The set is kept privately and is not in this repository:
`python -m remediator.jev_eval build` makes one from your own ledger, and
`REMEDIATOR_JEV_EVAL` says where it is (default `private/jev_eval.json`, a folder git
ignores); without it `replay` stops and the tests that read it are skipped.

## Limits

- Nothing expires the stored Jev contexts, candidates, signals or raw evidence.
- Thresholds, `suggest` and `auto` modes are built as a promotion path (`remediator policy`,
  [judges.md](judges.md#promoting-a-judge-shadow-suggest-auto)) but have run on synthetic
  rows only; Jev's scores are not calibrated, and thresholds have no recommended value.
