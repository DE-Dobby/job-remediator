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

A **policy** is a mode and two thresholds for one error type and one judge (`jev`, `llm` or
`model`); `all` is the default for types with no policy of their own. A fresh ledger has one:
`all`, `jev`, `shadow`, no thresholds. A policy is stored as versions
(`cascade_policy`, one active per type and judge), every change is a row in `policy_history`
(who, when, from which version, a note, whether it was forced, and what the check said), and
the version that was in force is stored on every decision (`decision.policy_id`).

| Mode | What the judge does | Needs |
|---|---|---|
| `shadow` (default) | its score is stored; nothing reads it | |
| `suggest` | **a one-way gate.** When the rules would re-run (`retry`, `retry_after`, `adjust`) and the judge's score for the rule's own candidate is at or below `t_reject`, the failure is escalated instead, and a person is told ([notify.md](notify.md)). Nothing else changes: it never picks another candidate, never turns an escalation into a re-run, never skips a check | thresholds |
| `auto` | the judge must accept: of the candidates the code declared eligible, the first (in the rule's order) with a score at or above `t_accept` is run. The rule's own answer when it is accepted, otherwise another of the rule's allowed delays. If the rule's answer is rejected, or no candidate is accepted (rejected, in between, or no answer for some), the failure is escalated with the scores attached. No usable answer for any candidate: the rule decides, as if there were no judge | thresholds, and `remediator policy check` must pass |

What does not move in any mode: the decision is first made by code. The rule's answer, the
error type's `retryable`, re-run safety (a job declared unsafe or not declared is held), the
attempt cap, the as-is cap, recurrence and capacity checks, and the graph's cautions all run
**before** the judge is asked, and a failure they stop is escalated with the judge never
consulted. Candidates are built by code and flagged eligible by code; a judge scores only
those and adds none. In `auto` a candidate other than the rule's is only ever one the rule
itself lists (`allowed_delays`), and a re-run the graph turned into a wait is not changed.
`tests/test_promotion.py` checks that no score, in either mode, makes a decision less
careful than the rules' own (including with the job declared unsafe or undeclared), and
`tests/test_rerun_safety.py` is unchanged.
With several judges in a non-shadow mode, each one can only add escalations to the others.
`observe` mode and a judge that errors, times out or has no thresholds change nothing. A
gate that itself fails leaves the rule's answer.

The decision records it: `decided_by` is the judge that tightened or chose (`jev`, `llm`,
`model`; `rule` otherwise), `mode` is the strongest mode the judges were in, and the reason
says what happened ("the jev judge rejects this re-run (score 0.05 <= t_reject 0.20, mode
suggest): escalated instead").

`REMEDIATOR_MODEL` caps the small classifier: `off` (default) and any other word turn it
off; `shadow` scores and stores; `suggest` and `auto` also let its policy row act, never
past that word (a `model` policy in `auto` under `REMEDIATOR_MODEL=suggest` acts as
`suggest`). `remediator policy show` says when the cap applies.

### The commands

```sh
remediator policy show [ERROR_TYPE] [--judge jev|llm|model] [--json]
remediator policy set ERROR_TYPE [--judge J] [--mode shadow|suggest|auto]
                      [--t-reject X] [--t-accept Y] [--note TEXT] [--by NAME] [--force]
remediator policy check ERROR_TYPE [--judge J] [--t-reject X] [--t-accept Y] [--env E]
remediator policy history [ERROR_TYPE] [--judge J] [--json]
remediator policy rollback ERROR_TYPE [--judge J] [--to POLICY_ID] [--force]
```

`set` makes a new version; what is not given stays as it was. `suggest` and `auto` need both
thresholds (`0 <= t_reject < t_accept <= 1`). `rollback` makes the previous version (or
`--to`) the active one again; it is a history row of its own. A set that changes nothing says
so and writes nothing. Thresholds are not environment variables.

A first promotion, for one type:

```sh
remediator policy check commit_conflict --t-reject 0.2 --t-accept 0.8    # what would have happened
remediator policy set commit_conflict --mode suggest --t-reject 0.2 --t-accept 0.8 --note "first look"
remediator policy history commit_conflict
remediator policy rollback commit_conflict                               # undo it
```

### The promotion check

`policy check` replays what the ledger recorded. Its rows are decisions that re-ran something,
have a final outcome (`succeeded`, `failed_same`, `failed_other`; the environment is
`--env`, default every one) and have a stored score of that judge for the candidate that ran.
For the thresholds given (default: the active policy's) it prints, for **suggest** and for
**auto**:

- `n`, and how many of them a person labelled (`remediator label`);
- escalations the judge would have added, split into **saved** (the re-run failed again: a
  try, and the wait for it, saved) and **cost** (the re-run succeeded: a person looks at
  something that would have fixed itself);
- re-runs it would have let go that were **unsafe** (the outcome carries a
  `safety_violation` or `appropriate = no`) and how many failed again.

`set --mode auto` runs the same check with the thresholds the new version would have and
refuses unless `n >= REMEDIATOR_PROMOTE_MIN_N` (default `50`) and the auto unsafe allows are
at most `REMEDIATOR_PROMOTE_MAX_UNSAFE` (default `0`). Changing a threshold of a policy that
is in `auto`, and rolling back to a version that was `auto`, run it again, so an edit or a
rollback is no way around it. `auto` cannot be set for `all`, only for one error type.
`--force` sets it anyway; the history row then says `forced`, with the numbers the check
had. `policy check` exits 1 when the check would refuse.

Read the numbers for what they are. Only re-runs that happened have outcomes, so what a judge
would have done to a failure the rules escalate is not measured; "unsafe" is what people
labelled, so without labels it is zero and says nothing; and thresholds chosen on a replay and
then checked on the same replay are optimistic. The minimums are a floor, not evidence that a
judge is good: label a sample (`remediator label`), keep a later block aside, and open
`suggest` first, where the worst a judge can do is send a person a failure that would have
healed itself.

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

A judge (the rules, the small model, the language-model judge) only ever sees what the
ledger recorded. When a person resolves an escalated failure, `remediator resolve` records
what they did and `remediator export training` writes it out as JSONL (error context,
exception, candidate fixes, chosen fix, whether the next run succeeded) for a later
fine-tune or an evaluation set. Three limits:

- Every text in the export is redacted first (`remediator/redact.py`), and the export is an
  allow-list of fields, not a dump of the failure row.
- A resolution is one person's action, not ground truth: `next_run_succeeded` says what
  followed, not that the action caused it. Treat records with `rerun_as_is` or `ignore`
  as negative or neutral examples, never as "re-run is safe".
- `remediator errors promote` creates catalog entries with provenance
  `learned-from-resolution` and approval `pending`. A judge may cite them as context; none
  of them enables a re-run.

No judge is trained or called by this repository on these records; the export is the
hand-off.
