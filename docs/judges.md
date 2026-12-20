# Judges: Jev, a local language model, the classifier

A judge answers one question about one candidate action: *will the next attempt of this run
complete if this action is taken?* It returns a probability between 0 and 1, which is stored
as a `judgment` row with the judge's name, the model version and the prompt version. All
judges work the same way, and every guardrail in [jev.md](jev.md) and
[ontology.md](ontology.md) (section 6.6) applies to each of them:

- they run in shadow until you promote one: the rule decides, and no threshold reads a
  score. A judge acts only where a policy row says so for that error type
  ([below](#promoting-a-judge-shadow-suggest-auto)), and then only to make a decision
  more careful, until `auto`, which has to pass a replay first;
- the candidate set is closed: code builds it and decides which candidates are eligible; a
  judge scores only eligible ones and can add none;
- only the allow-listed state is sent (`shadow.build_context`), checked a second time by
  `jev.unsafe_strings`; the graph facts are part of that state when `REMEDIATOR_GRAPH=on`;
- a slow, failing or malformed answer is stored as a status and changes nothing.

| judge (`judgment.judge`) | what it is | switched on by |
|---|---|---|
| `jev` | the hosted Jev API ([jev.md](jev.md)) | `JEV_API_KEY` in the process environment |
| `llm` | a language model served on this machine (Ollama) | `REMEDIATOR_JUDGES` has `llm` and `REMEDIATOR_LLM_MODEL` names a model |
| `model` | the small trained classifier ([classifier.md](classifier.md)) | `REMEDIATOR_MODEL=shadow` (or `suggest`, `auto`: how far its policy may act) |

Without Ollama, or without a model named, the `llm` judge is simply off.

## The local language-model judge

`remediator/llm_judge.py` sends the same question and criteria as Jev (`jev.QUESTION`,
`jev.CRITERIA`) and the same state to `POST <url>/api/chat`. Temperature is 0 and the seed is
fixed (`REMEDIATOR_LLM_SEED`), so the same state gives the same answer on the same model.
Only the allow-listed state leaves the process, and by default it goes to `127.0.0.1`.

There are two ways to turn the answer into a number, chosen by `REMEDIATOR_LLM_SCORE` and
stored in the prompt version, so the two never share a rate:

- `logprob` (default, prompt version `v1-logprob`): the model is asked to answer `yes` or
  `no`, and the score is P(yes) / (P(yes) + P(no)) over the first token's top
  alternatives, from the log-probabilities the server returns. This is the model's own
  distribution over the two answers. A server that returns no log-probabilities gives a
  `malformed` status; the number is never guessed.
- `selfreport` (`v1-selfreport`): the model is asked for a JSON number between 0 and 1.
  This number is **self-reported**: a small model writing "0.7" is not producing a
  calibrated probability, only a label with the model's own scale. Use it only where
  log-probabilities are not available, and compare it with nothing else without saying so.

A `-graph` suffix (`v1-logprob-graph`) marks a state that carries graph facts, as `v2-graph`
does for Jev. A call that exceeds `REMEDIATOR_LLM_TIMEOUT_S` is stored as `timeout`; a failure
waits for at most twice that for all of its candidates, and only when the judge is on.

| setting | default | |
|---|---|---|
| `REMEDIATOR_JUDGES` | `jev` | comma list: `jev`, `llm` |
| `REMEDIATOR_LLM_URL` | `http://127.0.0.1:11434` | an Ollama-style server |
| `REMEDIATOR_LLM_MODEL` | (none) | model tag, for example `llama3.1:8b` |
| `REMEDIATOR_LLM_SCORE` | `logprob` | or `selfreport` |
| `REMEDIATOR_LLM_TIMEOUT_S` | `20` | per call |
| `REMEDIATOR_LLM_SEED` | `7` | |

Cost: Jev is a metered API call per candidate; a local model has no per-call fee but needs
the machine, its memory and some hundreds of milliseconds per call on a laptop. Nothing about
the model is stored in the repository or the bot's home folder; Ollama keeps its files where
it keeps them by default.

## Promoting a judge: shadow, suggest, auto

Each policy covers one error type and one judge (`jev`, `llm` or `model`). The
initial `all` policy puts Jev in `shadow` with no thresholds. A type-specific
policy takes precedence over `all`.

| Mode | Effect on a retry the rule has already allowed |
|---|---|
| `shadow` | Record scores for later review. |
| `suggest` | Escalate to a person if the score is at or below `t_reject`. |
| `auto` | After a passing replay, escalate if the score is below `t_accept`. |

The judge only screens the rule's first candidate. Other delays can be scored
for analysis. They have no observed outcome for that decision, so the judge
cannot substitute them. No mode can authorize a retry blocked by write checks,
budgets or any other rule. A missing score for the first candidate leaves the
rule in charge. With several judges, any active judge can request human review.

`REMEDIATOR_MODEL` caps the classifier's policy. The default `off` disables
scoring. `shadow` limits it to recording scores. With `suggest`, a matching
`auto` policy can only reject at `t_reject`. An unrecognized value disables
the classifier. See [the classifier guide](classifier.md).

### The commands

```sh
remediator policy show [ERROR_TYPE] [--judge jev|llm|model] [--json]
remediator policy set ERROR_TYPE [--judge J] [--mode shadow|suggest|auto]
                      [--t-reject X] [--t-accept Y] [--note TEXT] [--by NAME] [--env E]
remediator policy check ERROR_TYPE [--judge J] [--t-reject X] [--t-accept Y] [--env E] [--json]
remediator policy history [ERROR_TYPE] [--judge J] [--json]
remediator policy rollback ERROR_TYPE [--judge J] [--to POLICY_ID] [--env E]
```

`set` keeps omitted thresholds from the active policy. Both `suggest` and
`auto` require `0 <= t_reject < t_accept <= 1`. Check the exact environment
you plan to run in. The replay defaults to `production`, while a local ledger
normally uses `reproduction`.

```sh
remediator policy check commit_conflict --t-reject 0.2 --t-accept 0.8 --env reproduction
remediator policy set commit_conflict --mode suggest --t-reject 0.2 --t-accept 0.8 --note "trial"
remediator policy history commit_conflict
```

### The promotion check

Replay uses the configured judge version and prompt, including graph mode.
For a trained classifier the model file must match the replay environment.
It counts eligible rule decisions with a score recorded by decision time and
an observed final outcome. An unrelated or unconfirmed human intervention
cannot supply a positive example. A negative safety review or failed output
check still counts against the retry.

`policy check` exits with code 1 when the replay fails. Enabling `auto` requires
all of the following.

- One specific error type and at least `REMEDIATOR_PROMOTE_MIN_N` decisions
  (default 50).
- A human review (`remediator label`) for every retry that would be accepted.
  A safety violation, an inappropriate action, a negative confirmation or
  a failed output check on any accepted retry blocks promotion.
- A passed output check on every accepted successful retry. At least one
  tenth of the minimum sample size, rounded up (default five), must be
  accepted, reviewed successes with verified output.
- Higher success rate among accepted retries than among all rule retries,
  and more failed retries avoided (`saved`) than successful retries withheld
  (`cost`). A failed output check counts as a failure. Unverified green runs
  withheld by the judge count toward cost.

Setting or rolling back to `auto` repeats the replay under the policy lock,
even when the thresholds stay the same. `--force` and
`REMEDIATOR_PROMOTE_MAX_UNSAFE` can no longer waive these requirements.
The approval in `policy_history.check_result` is bound to the policy ID, error
type, thresholds, judge, environment, model and prompt versions. A missing
or stale approval leaves the rule in charge. After upgrading the ledger or
replacing a model, collect fresh scores and replay before relying on `auto`.
Use immutable model tags. Replacing weights under an unchanged external
service tag is invisible to this check.

Only retries that actually ran have outcomes. Keep a later evaluation period
separate from threshold tuning and check the number of additional human
reviews. Replay alone cannot establish the benefit on future jobs.

## Comparing judges

`remediator graph demo --compare --llm-model llama3.1:8b --llm-model llama3.2:3b` plays the
synthetic scenario ([ontology.md](ontology.md), 8.1), has every judge score every candidate
with and without the graph facts, and writes a side-by-side table to the HTML view and
`answers.json`: the rule's decision, the observed outcome where the ledger has one, the label
the scenario's author assumed where it has not (marked as assumed), each judge's score with
and without the graph facts, and the latency of each call.

What this can show is small. The scenario is made up, a few dozen candidates at most, and
most labels are assumptions; the public fixtures are collector outputs without outcomes, so
they cannot label anything. It is a way to see how the judges behave on the same states, not
a benchmark. Evaluating judges properly needs real outcomes in the ledger
([jev.md](jev.md#how-well-it-scores)).

## What a person's fix teaches the judges

[Record and verify a repair](classifier.md#record-a-repair) on the immediate
retry of the failed run. A later day's success cannot verify a repair.
The local classifier can use a matching reviewed action when training on
recorded candidates. A process exit alone cannot supply a positive label.
Repeated, consistent manual repairs can add context on escalation. They
cannot authorize a retry or change a setting automatically.

`remediator errors promote` creates pending catalog entries for review.
`remediator export training` exports selected, redacted fields for offline
analysis. Neither operation trains a language model.
