# Judges: Jev, a local language model, the classifier

A judge answers one question about one candidate action: *will the next attempt of this run
complete if this action is taken?* It returns a probability between 0 and 1, which is stored
as a `judgment` row with the judge's name, the model version and the prompt version. All
judges work the same way, and every guardrail in [jev.md](jev.md) and
[ontology.md](ontology.md) (section 6.6) applies to each of them:

- they run in shadow: the rule decides, and no threshold reads a score;
- the candidate set is closed: code builds it and decides which candidates are eligible; a
  judge scores only eligible ones and can add none;
- only the allow-listed state is sent (`shadow.build_context`), checked a second time by
  `jev.unsafe_strings`; the graph facts are part of that state when `REMEDIATOR_GRAPH=on`;
- a slow, failing or malformed answer is stored as a status and changes nothing.

| judge (`judgment.judge`) | what it is | switched on by |
|---|---|---|
| `jev` | the hosted Jev API ([jev.md](jev.md)) | `JEV_API_KEY` in the process environment |
| `llm` | a language model served on this machine (Ollama) | `REMEDIATOR_JUDGES` has `llm` and `REMEDIATOR_LLM_MODEL` names a model |
| `model` | the small trained classifier ([classifier.md](classifier.md)) | `REMEDIATOR_MODEL=shadow` |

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
