# A small classifier trained on the ledger

**Design, and a first version of it** ([section 8](#8-where-it-lives); what was built is
listed in [What is built](#what-is-built)). It adds a third judge to the chain of
[ontology.md](ontology.md#6-how-jev-uses-the-graph): a small model that learns from the
remediator's own history. It is not an LLM and not a local chat model. It fits inside the
existing guardrails (6.6) and replaces nothing.

```text
rules  ->  (small model + Jev)  ->  human
```

Rules still produce every candidate and every decision today. The model adds a score
next to Jev's, stored the same way, read by nothing until a mode is opened.

## What is built

Section 8's first version. It scores in shadow; whether its score is ever read is a policy
row (`remediator policy`, [judges.md](judges.md#promoting-a-judge-shadow-suggest-auto)), capped
by `REMEDIATOR_MODEL`. Everything not listed here is still design.

| Part | State |
|---|---|
| `REMEDIATOR_MODEL` | `off` (default), `shadow`, `suggest` or `auto`; any other word is off. `shadow` and above score and store. `suggest` and `auto` are the highest mode the model's policy row may act in: the environment is a ceiling, the row (`remediator policy set <type> --judge model`) is the choice |
| Features | `model.features()`: categories, counts and signal keys of section 3, stored in `judgment.features` (migration 13) at judgment time, **also when there is no model** (status `no_model`), so the training data accumulates from the day `shadow` is turned on. Never log text, messages, config values or names (a test checks that) |
| Baseline | smoothed counts, `(succeeded + 1) / (outcomes + 2)` at the narrowest cell with at least 5 outcomes: (error type, mode, kind, setting, delay), then (error type, kind), then (kind), then all rows. No job-level cell yet; the job enters the logistic model through its counts |
| Logistic regression | scikit-learn L2, penalty chosen on the tail of the training block; serving is plain Python from the JSON weights. Kept only if its Brier score beats the counts on the later block by more than 0.005, else the counts are the model (`evaluation.chosen`) |
| Model file | `model.json` (and `model-<version>.json`) in `REMEDIATOR_MODEL_DIR`, JSON; the version is a hash of its content. Loading refuses another ledger schema or feature version: that is `no_model` |
| `remediator model train` | one row per run and incident, time split per job (the later 30% of each job tests), the minimum data of section 6 per error type (`REMEDIATOR_MODEL_MIN_OUTCOMES`, 10 runs, 3 jobs, both classes); production rows only unless `--env`. Refuses, saying how much there is, when no type has enough |
| `remediator model eval` | writes nothing: the later block scored by the rules alone, the counts, the logistic model and Jev's stored scores, with a reliability table |
| `remediator model explain [--failure ID]` | the weights and counts, and for a failure the stored features and what moved its score |
| `remediator label <decision> [--appropriate yes\|no] [--safety-violation TEXT]` | writes `outcome.appropriate` / `safety_violation` |
| Optional extra | `pip install 'job-remediator[model]'` (scikit-learn); without it `train` builds the counts and says the logistic model was not tried |

Built since: thresholds, modes and their promotion path are the generic one of
[judges.md](judges.md#promoting-a-judge-shadow-suggest-auto): per error type and judge,
`suggest` as a one-way gate that can only escalate, `auto` only after a replay passes. Each
judge is gated on its own policy; with several in a non-shadow mode each can only add
escalations to the others. The combination "by agreement" below is **not** built.

Not built: the cascade with Jev (agreement of the two), calibration (the
reliability table is only reported), held-out jobs, the drift check, the retrain cadence,
the `model_version` check on the judge, the Airflow-history bootstrap, the unknown-type
head and gradient-boosted trees. Nothing reads the score unless a `model` policy is in
`suggest` or `auto` and `REMEDIATOR_MODEL` allows it: `REMEDIATOR_MODEL=shadow` changes no
decision. It has run on synthetic ledger rows and a real Postgres in tests only; no real
ledger has trained it, so there are no accuracy numbers.

## 1. What it predicts

Two targets were considered.

| | Target | Why / why not |
|---|---|---|
| (a) | error type, for failures the rules leave `unknown` | Few examples: `unknown` is rare by construction, labels arrive only when a person reclassifies, and a wrong type selects a wrong rule. Worst fit for a model that may only be conservative. **Deferred.** |
| (b) | P(next attempt of the run succeeds \| failure, candidate) | The same target as Jev ([6.2](ontology.md#62-what-jev-is-asked-to-predict)): observed, one label per decision, and the candidates already exist. **First version.** |

So the first version is (b) only: *for each eligible candidate, the probability that the
run completes inside its observation window.* The classifier never names an error type
and never invents a candidate. (a) can come later as a suggestion-only second head, with
the classifier's output stored as a proposal for a person to confirm.

**Relation to Jev.**

| | Jev | Small model |
|---|---|---|
| Learns from | a general model; the ledger only enters as a count in the prompt | this ledger only |
| Cost per score | one call, about 0.2s, a vendor key | microseconds, local, no network |
| Strong where | no history: it scores from the wording | much history: it uses every signal and count |
| Weak where | track record is the main thing it separates on ([jev.md](jev.md#how-well-it-scores)) | cells with few outcomes |
| Fails as | timeout, error, malformed (`unresolved`) | `no_model` (below the data minimum) |

Both score the same candidate, both are stored in `judgment` (`judge='model'`, with the
model version), and **neither runs before the other**: the model is cheap enough to
always run, and Jev is called regardless in shadow. In `suggest` and `auto` the
combination is by agreement, never by an average of two uncalibrated numbers:

- both accept: accepted;
- both reject: rejected;
- anything else (one ambiguous, unresolved, or they disagree): ambiguous, which is the
  rule's answer in `suggest` and a human in `auto`.

This makes a disagreement cost a review, which is the right way round. When Jev is
unavailable the model alone may reject but not accept; when the model has no data, Jev
alone is as today. A later step may skip the Jev call when the model is already far
inside a band, which saves calls but only after replay shows no accepted candidate would
change.

## 2. Hard guardrails

These are code, not model settings, and apply to any judge ([6.6](ontology.md#66-guardrails)).

- **Closed set.** The model scores candidates from `candidates.generate()`. It outputs a
  number, never an action or a value. Nothing else can become a decision.
- **Never overrides** re-run safety, `retryable=false`, or an error type whose rule
  escalates (`commit_state_unknown`, hangs that may have committed). Those have no
  eligible candidate, so there is nothing to score. Eligibility is checked before the
  score and again on the selected candidate.
- **More conservative only, until promoted.** In `suggest` the model can turn the rule's
  answer into `escalate` (reject) but cannot select a candidate the rule did not
  choose. Selecting a different candidate, and anything that makes a re-run happen that
  the rule would not make, is a promotion with its own evidence.
- **Stop conditions and caps** (attempts, as-is cap, ceilings, budgets) run on whatever
  is selected. The model cannot add an attempt.
- **Unknown input is not safe input.** A feature that cannot be known is `unknown`, a
  value of its own. A failure with an out-of-vocabulary signal or an unseen error type
  gets no model score (`no_model`), not a guess.

**Modes, per error type, in order.** A step needs an explicit owner decision recorded
in the ledger, and any trigger below drops the type back to `shadow`.

| Step | What the model may do | Evidence to enter |
|---|---|---|
| `shadow` | score and store; nothing reads it | at least the minimum data of section 6 for that type |
| `suggest` | show its score on an escalation; may only tighten (rule answer to `escalate`) | calibrated on a later time block; no wrongly allowed re-run in the replay; a person has reviewed a sample of its rejects without seeing the score |
| `auto` | choose among eligible candidates; a rejection escalates | `suggest` ran long enough to be measured on real outcomes; zero safety violations; the reviewed sample agrees; cost and review load are within the cap |
| rollback | to `shadow` | any `safety_violation`, a drift alarm (section 6), or a rule or schema version change that the model was not retrained for |

`auto` is built as the generic gate of [judges.md](judges.md#promoting-a-judge-shadow-suggest-auto):
it is refused unless the replay (`remediator policy check`) has enough decisions and no
unsafe allow, and `--force` is recorded. The other evidence in the table (a calibrated later
block, a person's review of the rejects, a drift alarm that drops the type back to `shadow`)
is for the owner to look at; the code does not check it, and nothing drops a type back to
`shadow` by itself: `remediator policy rollback` does.

## 3. Features

Only what exists at judgment time, from the fixed vocabulary and the ledger. The
allow-list of [6.1](ontology.md#61-what-may-be-sent-to-a-model) applies, and is stricter
here than needed since nothing leaves the machine; keeping the same list means the same
audit covers both judges.

| Group | Features |
|---|---|
| Failure | `error_code`, `failure_mode`, rule provenance (`reproduced` / `by_name`), `job_type`, `job_kind` |
| Signals | presence of each key in the fixed vocabulary (multi-hot); `kind` counts; bucketed numbers behind the classification (shuffle bytes per partition, stage shape, exit code) |
| Attempt and run | attempt number, attempts left, `retry_after` delay band, earlier attempts of this run: how many, their error types, whether the knob was already raised |
| Candidate | kind (`adjust` / `retry` / `retry_after`), `target_path`, step size as a ratio of the current value, delay band, whether it is the rule's answer |
| Job | failures and outcomes of this job in the last 30 days, run-safety state (`yes` / `no` / `unknown`), has a kept override |
| Incident | whether the failure is in a suspected incident, its member count, how many members share the resource |
| Track record | per (job, error type, action), (error type, action): `succeeded`, `failed_same`, `failed_other` as counts and the smoothed rate of [section 7](ontology.md#7-write-back-and-evaluation), `env` kept apart |

**Never a feature:** raw log text, `error_text`, exception messages, `raw`, `config`
values other than the candidate's own knob, environment values, secrets, data values,
and any name (job, DAG, table, path, host, pod, user). The job's identity is the internal
`job_id` and enters only through its counts, so the model cannot memorise a name and
cannot be read as a statement about one. `appropriate` and any outcome field are
labels, never inputs.

**Judgment time only.** The row is built by one function that takes `context_as_of`, the
moment the judgment was made, and reads facts stored before it: outcomes whose
`observed_at` is earlier, signals as stored then, declared outputs valid then. The same
function builds training rows (with the stored `context_as_of` of each judgment), so
training and serving cannot differ. The features are stored on the `judgment` row (as
the context is today) so a later model can be trained on exactly what was seen, and a
reclassification or a changed rule cannot rewrite history. Track-record counts for a
training row exclude that run and its incident, otherwise a row would be explained by
its own outcome.

## 4. Labels

Target: the run-success status of [6.2](ontology.md#62-what-jev-is-asked-to-predict) on
the outcome row of the decision that was taken.

| Outcome status | Label |
|---|---|
| `succeeded` | 1 |
| `failed_same`, `failed_other` | 0 |
| `pending`, `unobserved`, `cancelled`, `not_run` | not used. `unobserved` and `cancelled` are missing, not failures. |

Further rules:

- **Delay.** A label exists only after the observation window (`REMEDIATOR_OBSERVE_WINDOW_S`,
  6h as a placeholder) plus the run time. Training uses rows whose outcome is final at
  the training cut; later rows are simply absent. A `retry_after` of 900s still waits
  for its window, so the newest hours of data are never in a training set.
- **One observation per run and per incident**, as in the counts, so an outage of fifty
  jobs is one example.
- **Only the chosen candidate has a label.** The rule picked it, so the sample is biased
  towards what the rules already do. The model therefore learns "given the rule's
  action, does it work", and has no evidence about unchosen candidates. That is why
  promotion past `suggest` needs the people-labelled sample and, for the as-is delays,
  reproduction-job runs (kept as `env=reproduction`).
- **Human labels.** `reclassify` fixes the stored error type, and a reclassified
  failure is retrained under its new type. The `outcome.appropriate` and
  `safety_violation` columns exist, but no command enters them yet; a small
  `remediator label` command is part of the first version. They are evaluation data
  (is the model right where success is not the whole story) and the veto, not the main
  training target.
- **Imbalance.** Most as-is retries of transient types succeed and most escalations have
  no label at all. Use class weights or per-type calibration, not resampling; report
  metrics per error type, since a pooled AUC is dominated by the easy types. A type with
  only one class observed gets no model, and its counts are the answer.
- **Environment.** `reproduction` rows train only with an `env` feature and are never
  mixed into production metrics.

## 5. Model choice

Start with the least that could work, and require each step to beat the one below.

1. **Baseline: per-cell counts with Bayesian smoothing**, the formula already in
   section 7 (Beta prior `a, b`), at the narrowest level with enough observations. Needs
   no dependency.
2. **Logistic regression** over the features of section 3, one model, with `error_code`
   and candidate kind as features and L2 strength chosen on a later block. Its weights
   can be printed (`model explain`), which is the main reason to start here.
3. **Gradient-boosted trees** (scikit-learn `HistGradientBoostingClassifier`, or LightGBM)
   only if they beat (2) after calibration on a held-out later block by a margin that is
   larger than the block-to-block spread. Monotone constraints on the track-record
   features (more success must not lower the score).

**The model must beat, on the same later-time rows:** (i) the rules alone, meaning "the
rule's action is always accepted", (ii) the track-record counts alone, (iii) Jev's
stored scores, and (iv) a combination of (ii) and Jev. If it does not beat (ii), it is
not worth an extra dependency, and the right result is "keep the counts".

Operational shape: an optional extra (`pip install job-remediator[model]`), CPU only,
no GPU and no network. Training takes seconds for the volumes in sight (thousands of
rows, tens of columns). The artifact is a small file (weights or a serialised tree
model plus the feature list and category maps), versioned with the **ledger schema
version and the feature-set version**; loading refuses a mismatch and the judge reports
`no_model`, which is the same as not having one. Serialise with a data format (JSON or
the library's own text format) rather than pickle, so a model file is not code.

## 6. Training and evaluation

**Split.** By time, per job: for each job, the earlier part of its judgments trains, the
later part tests; a few jobs are held out entirely to see how a new job fares. Duplicates
per run and incident are removed first. Random k-fold is not used: it leaks a run's
neighbours into its own test.

**Calibration.** Report a reliability table per score band (observed success rate and
count per band) on the later block, per error type where the data allows, and fit a
monotone calibration (isotonic or Platt) on a block separate from the test block. Jev
was overconfident in the middle; the same table is the way to compare. Thresholds
`t_accept` and `t_reject` come from this table, never from reading a score as a
probability.

**Metrics, in order of importance.**

| Metric | Target |
|---|---|
| Wrongly allowed re-runs (a re-run the model accepts that a person or a `safety_violation` calls wrong or unsafe) | **0** on the replay; any non-zero blocks `auto` |
| Escalations avoided (a failure the rule escalates and a person would have had to handle, that the model resolves safely) | none in `suggest`: the model cannot remove an escalation the rule makes, so this stays 0 until a later promotion |
| Unneeded re-runs avoided (rule re-runs, model rejects, outcome was `failed_same`) | the benefit of `suggest` |
| Good re-runs lost (rejects that would have succeeded) | bounded by the review capacity |
| Cost per failure | model: about zero; Jev calls; human minutes for the ambiguous band |
| AUC and Brier per type | for comparison only, not a gate |

All are computed by replaying stored scores, so changing a threshold costs no new call.

**Minimum data before any threshold is set**, per error type (starting values, to be
fixed by the owner, section 9): at least 30 final outcomes with both classes, from at
least 10 distinct runs and 3 distinct jobs, and enough of the later block to put 5
events in each band that is used. Below that the model is off for the type
(`no_model`) and counts decide. For the first `auto` step also a person-reviewed
sample, with the size set by the allowed unsafe rate (zero events in *n* reviewed
cases only bounds the rate at about 3/*n*).

**Retrain cadence.** On a schedule (weekly) and on events: a rule or classifier version
changes, the schema version changes, a new error type appears, the drift check fails.
Training reads outcomes only up to a stored cut. A retrained model is evaluated on the
newest block against the model in use and replaces it only when it is not worse; every
replacement is recorded.

**Drift check.** Per type, compare the recent block with the training block:
signal-key frequencies, share of `unknown` features, score distribution, and
observed rate against predicted in each band. A breach marks the type `shadow` (section
2). A rule change (new delay, new step) changes what the candidate means and is a
version event even if no number moved.

## 7. Cold start and bootstrap

**New user, no history.** The model is off. Rules decide; Jev (if keyed) scores in
shadow; the track-record counts accumulate with every outcome and are the first thing
that becomes useful (they already exist and need no dependency). The classifier only
learns from the ledger the user's own installation writes. `remediator model eval`
says "not enough data" with the numbers missing, and nothing else is promised. No
pre-trained model is shipped: it would carry another site's failures and an unknown
distribution.

**A team with Airflow history.** The past cannot be turned into training rows
faithfully. What Airflow keeps, and what is missing:

| Available | Missing |
|---|---|
| failed and later-successful task instances, try numbers, durations, states, DAG and task ids, clear events | **No decision.** Past failures have no decision id, no candidate and no judgment: nobody recorded which action was taken on what. |
| task logs (while retained), from which `observe` can read signals and an error type | the Spark-side evidence (pod status, History Server) once the pods are gone, so signals are thinner than a live collection |
| the next try's state | whether the action was a retry, a delay or a setting change: only the try gap shows, and Airflow's own retry is the only "action" it can have been |
| | declared outputs and re-run safety at that time |

So a reconstruction is possible only for a narrow, honest case: **Airflow's own retry
after a failure, as the action `retry` / `retry_after`, with the delay read from the
try timestamps**, labelled by whether the next try completed. Run `remediator observe`
over the retained logs and store the rows as `env=history`, a third environment that
trains only the track-record counts and the feature priors and **never counts towards
any evidence for a mode**. Their features are the signal set available at read time,
and the row says which. Settings changes, anything where the evidence is thin, or any
case where the try was cleared and re-run by hand, are left out rather than guessed.

This gives counts to start the smoothing priors and a rough view of how transient
failures behave; it does not give a validated model. The first real evidence still
comes from decisions made after the install.

## 8. Where it lives

| Part | Content |
|---|---|
| Module | `remediator/model.py` (features, train, score) next to `jev.py`; reuses `candidates.py` and the judgment writer so the model is one more judge |
| CLI | `remediator model train [--cut TS]`, `model eval [--type T]` (reliability, per-type metrics, baselines, the replay), `model explain [--failure ID]` (weights or contributions, and the counts used), `remediator label` (enter `appropriate` / `safety_violation`) |
| Config | `REMEDIATOR_MODEL` (`off` default \| `shadow` \| `suggest` \| `auto`: the highest mode its policy may act in), `REMEDIATOR_MODEL_DIR`, `REMEDIATOR_MODEL_MIN_OUTCOMES`; thresholds and mode per error type are rows in the ledger (as `cascade_policy` is), not environment variables |
| Storage | the model file in `REMEDIATOR_MODEL_DIR`, never in the ledger or the repository; a ledger table `model_version` records its hash, ledger schema version, feature-set version, training cut, rows, and the evaluation numbers; every score is a `judgment` row naming that version |
| Ledger | a `judgment.features` column (what was seen), the `appropriate` / `safety_violation` writers; both through a numbered migration |
| Dependency | optional extra `[model]`; without it the command says so and the judge reports `no_model` |

**First version.** Baseline counts and the logistic regression of section 5, shadow only,
`commit_conflict` and the as-is `retry` types first (most outcomes, a rule-owned
candidate set), the `judgment.features` column, `model train|eval|explain`, `label`,
the replay and reliability table. Success of this step is an honest answer to "does it
beat the counts", not a mode being opened.

**Deferred:** gradient-boosted trees (until the logistic one is beaten); the
unknown-type head (a); the Airflow history bootstrap beyond a read-only `observe` import;
combining with Jev beyond "agreement"; per-job models; any online learning (a model
changes only by a recorded retrain).

## 9. Open questions for the owner

1. Is "agreement of Jev and the model, else ambiguous" the right combination, or should
   the model alone be allowed to reject in `suggest`?
2. Minimum data per type (30 outcomes, 10 runs, 3 jobs): too low, too high?
3. Who labels (`appropriate`, `safety_violation`), how many cases a week, and where is a
   label entered? A `remediator label` command is assumed.
4. In `suggest` the model can only add escalations. Is that enough value to run it, or
   should the first promotion allow it to avoid an escalation the rule would make?
5. Observation window (6h now): does it hold for the jobs whose outcomes matter?
6. Is the extra dependency acceptable at all, or should the counts stay the only learned
   part until they are shown to be insufficient?
7. May history from Airflow (`env=history`) feed priors, given it records no decision?
8. Retraining: scheduled, or only by a person running `model train`?
9. Where does a model file live in a team install (shared directory, object store) and
   who may replace it?
10. The unknown-type head (a): wanted, and if so who confirms a proposed type?
