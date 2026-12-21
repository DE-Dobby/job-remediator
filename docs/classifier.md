# A small classifier trained on the ledger

The local classifier learns which rule-selected retries recover a job with correct
output. It uses structured observations in the PostgreSQL ledger. In shadow mode
it records a score alongside the decision. A promoted policy can send the
rule's choice to a person for review.

## What is built

Set the maximum mode with `REMEDIATOR_MODEL` and choose a policy per error type
with [remediator policy](judges.md#promoting-a-judge-shadow-suggest-auto).

| Part | State |
|---|---|
| `REMEDIATOR_MODEL` | `off` (default), `shadow`, `suggest` or `auto`; any other word is off. `shadow` and above score and store. `suggest` and `auto` are the highest mode the model's policy row may act in: the environment is a ceiling, the row (`remediator policy set <type> --judge model`) is the choice |
| Features | `model.features()` stores categories, counts and signal keys in `judgment.features` at judgment time, including in shadow mode with no model yet. [Input size](#measuring-the-input) is optional. |
| Baseline | smoothed counts, `(succeeded + 1) / (outcomes + 2)` at the narrowest cell with at least 5 outcomes: (error type, mode, kind, setting, delay), then (error type, kind), then (kind), then all rows. No job-level cell yet; the job enters the logistic model through its counts |
| Logistic regression | scikit-learn L2, penalty chosen on the tail of the training block; serving is plain Python from the JSON weights. Kept only if its Brier score beats the counts on the later block by more than 0.005, else the counts are the model (`evaluation.chosen`) |
| Model file | `model.json` (and `model-<version>.json`) in `REMEDIATOR_MODEL_DIR`, JSON; the version is a hash of its content. Loading refuses another ledger schema or feature version: that is `no_model` |
| `remediator model train` | one row per run and incident, time split per job (the later 30% of each job tests), the minimum data of section 6 per error type (`REMEDIATOR_MODEL_MIN_OUTCOMES`, 10 runs, 3 jobs, both classes); production rows only unless `--env`. Refuses, saying how much there is, when no type has enough |
| `remediator model eval` | writes nothing: the later block scored by the rules alone, the counts, the logistic model and Jev's stored scores, with a reliability table |
| `remediator model explain [--failure ID]` | the weights and counts, and for a failure the stored features and what moved its score |
| `remediator label <decision> [--appropriate yes\|no] [--safety-violation TEXT]` | writes `outcome.appropriate` / `safety_violation` |
| Optional extra | `pip install 'job-remediator[model]'` (scikit-learn); without it `train` builds the counts and says the logistic model was not tried |

Training is explicit. After a schema upgrade, retrain in shadow and check the
new model's scores before promotion. The sections on calibration, drift,
scheduled training, new model families and historical imports describe design
options. Current policy checks are in [judges.md](judges.md#the-promotion-check).

## Measuring the input

Provide a count from a complete, immutable input snapshot **before** a retry.
For example, pass `core.judge(run, input_rows=count)` or use
`remediator judge orders run-42 1 --input-rows 86000`. The Airflow integration
[finds the count itself](airflow.md#input-row-counts) when it is cheaply
available. Reuse trusted metadata when available. Counting a large table may cost an additional scan. Never
substitute rows already delivered, processed or written. Omit the count if
row widths, memory costs or processing logic differ materially across jobs.

The counts model can pool comparable memory increases across known failure
modes. It records the input count and both candidate sizes in MiB. It matches
the environment, job type, error, setting, sizes, attempt number and signals.
Only the rule's first choice on a batch safe to retry outside an incident
qualifies: declared `rerun_safe: "yes"`, or a failed attempt whose
[output verification](verification.md) showed that nothing was written. Other candidates follow the existing scoring path.

For each group the earlier 70% of decisions supply two ranges. Only outcomes
known before the later block count toward them. Each range needs at least
five observations, two input sizes and two jobs. All successes must have
smaller inputs than all failures. At least five later examples must confirm
each range. The later examples cannot widen the ranges. Within a confirmed
range the model uses its smoothed success rate. Missing counts, unfamiliar
modes and conflicting observations fall back to the previous scoring method.

A size the ranges do not cover is never guessed:

| Size | Score |
|---|---|
| between the largest verified success and the smallest verified failure | no evidence (0.5), or the ordinary score if that is lower |
| above the smallest verified failure | the failure range's rate, or the ordinary score if that is lower |
| below every verified success | the ordinary score |

A size in the gap used to inherit the ordinary rate of its failure mode, which
mixed both sides and could approve a retry nobody had seen work. Now it holds.
The hold message names the largest size verified in that setting and how many
chunks of at most that size the batch would need. If memory grew in proportion
to rows, it also names about how much memory would fit. That figure is
untested and nothing applies it, unless [the memory retry](oom-retry.md) is turned on. A person can approve a separate
[partitioned recovery](partitioned.md) with chunks of the verified size.

Collect the count in shadow mode, retrain and repeat the
[policy check](judges.md#the-promotion-check). `model explain` lists learned
ranges for the counts model. Model files containing ranges use format 2 so
older readers decline them. No database migration is required for this feature.
When an input is too large, [partitioned recovery](partitioned.md) requires
separate authorization. A model score never grants that permission.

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

Judges can score the same candidate independently. Each active policy can
escalate the rule's choice. Combining scores by agreement is still a proposal.

## 2. Hard guardrails

These are code, not model settings, and apply to any judge ([6.6](ontology.md#66-guardrails)).

- **Closed set.** The model scores candidates from `candidates.generate()`. It outputs a
  number, never an action or a value. Nothing else can become a decision.
- **Never overrides** re-run safety, `retryable=false`, or an error type whose rule
  escalates (`commit_state_unknown`, hangs that may have committed). Those have no
  eligible candidate, so there is nothing to score. Eligibility is checked before the
  score and again on the selected candidate.
- **Only the rule's choice.** A judge can request review of the first eligible
  candidate. Alternative delays remain observations for analysis.

- **Stop conditions and caps** (attempts, as-is cap, ceilings, budgets) run on whatever
  is selected. The model cannot add an attempt.
- **Unknown input is not safe input.** A feature that cannot be known is `unknown`, a
  value of its own. A failure with an out-of-vocabulary signal or an unseen error type
  gets no model score (`no_model`), not a guess.

**Modes.** `shadow` records observations. `suggest` escalates scores below
`t_reject`. A valid `auto` approval escalates scores below `t_accept`. It is
tied to the error type, environment, judge version, prompt and thresholds.
The rule remains in charge when approval is missing or stale. Neither
`--force` nor rollback can bypass the [replay](judges.md#the-promotion-check).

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

The model uses the features recorded at judgment time and one example per
run and incident. A retry needs a final outcome. If a person intervened, a
single reviewed action must also match the candidate and the next attempt
of the same run and generation. Conflicting or unconfirmed actions are excluded.

| Evidence for that candidate | Label |
|---|---|
| Retry failed, output failed verification, reviewer rejected the action or reported a safety violation | 0, even if the process reported success |
| Success with a passed output check or an affirmative same-input verification and no negative evidence | 1 |
| Success without output evidence, missing outcome or unresolved intervention | Excluded |

### Record a repair

Record what changed **before** submitting the retry. For example, failure 42
led to resolution 17. After checking the original input and the output of
attempt 83, the reviewer also rated the decision (51) separately.

```bash
remediator resolve 42 --action config_change --key executor.memory --old 1g --new 2g --by operator
# Submit the retry through the existing scheduler, then verify its data.
remediator confirm-resolution 17 --attempt 83 --verified yes --by reviewer
remediator label 51 --appropriate yes
```

Use `--verified no` for a known wrong result. Leave the review open when
unsure. An appropriate decision alone cannot establish data correctness.
A different day's success cannot confirm the repair. Input identity beyond
the ledger's run and settings must be checked by the reviewer.

The classifier can learn from an exact setting change or unchanged retry
when it has the corresponding candidate and features. Repeated verified
manual fixes can inform escalation through the graph. Free text stays out
of the model. Run `remediator model train` explicitly. With `--cut`, an
observation or review recorded after the cut is excluded, including edited
feedback whose earlier value is unknown. Evaluate production and
reproduction environments separately.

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
