# Which action resolved this batch failure?

After installing the wheel, run `python -m remediator.casebook` from any directory.
It reads one local JSON Lines file. It needs no database, scheduler, model,
table format or service. Nobody consumes the answer automatically. It grants no
permission to retry, makes no safety decision and changes no rules or training data.

The ledger and `remediator report` already show decisions and subsequent outcomes.
Review can approve a retry or rate a decision. None of those facts alone verifies
that someone applied a particular action and checked the resulting business data
against the failed input. Record that evidence separately. Never infer it from a
green run the next morning.

## Compare a missing delivery with two reviewed cases

Suppose today's Python collector cannot open the orders file. Supply a comparable
success yourself. These synthetic logs also work outside the checkout.

```sh
previous=$(mktemp)
printf 'stage=ingest\ninput_rows=80\nsuccess\n' > "$previous"
printf 'stage=ingest\nFileNotFoundError: orders.csv\n' | remediator diagnose - --compare "$previous"
rm "$previous"
```

The new signal is a missing file. Today's row count is unknown. Check the date,
path, permissions and producer manifest before concluding the delivery is late.
See [more diagnostic examples](../examples/diagnose/README.md).

Use `advise --log` for a single failed attempt. In this example it supplies
`source_missing` and maps ingestion to `collect`. A person verifies that
the destination is empty and gets **80 expected rows** from
today's manifest. Never copy yesterday's count to fill a gap. If today's size
is unknown, omit `--input-size 80` from the advice query to get a hold.

Run in a POSIX shell with Python 3.10 or later. The confirmations below are synthetic.
For real work, use a restricted local file with a single writer. Use opaque aliases
for all identifiers. Never pass logs, commands, hostnames or secrets. Token validation
and the shared redactor cannot recognize every sensitive identifier.

```sh
book=$(mktemp)
delivery() {
  command_name=$1
  shift
  python -m remediator.casebook "$command_name" --file "$book" --job orders --error-code source_missing \
    --env lab --job-version a --target daily --schema v1 --stage collect \
    --write-state empty --input-size 80 "${@}"
}
for d in 01 02; do
  delivery record --case-id "d$d" --input-ref "snapshot$d" --action wait_for_delivery \
    --occurred-at "2026-01-${d}T08:00:00Z"
  python -m remediator.casebook confirm --file "$book" --case-id "d$d" \
    --input-ref "snapshot$d" --reviewed --applied --same-input-result resolved \
    --confirmed-at "2026-01-${d}T09:00:00Z"
done
python -m remediator.casebook check --file "$book"
signal=$(mktemp)
cat > "$signal" <<'JSON'
{"job":"orders","producer":"export","env":"lab","target":"daily","schema":"v1",
 "input_ref":"snapshot03","run":"succeeded","complete":true,
 "observed_at":"2026-01-03T07:59:00Z","deadline":"2026-01-03T08:10:00Z"}
JSON
printf 'stage=ingest\nFileNotFoundError: orders.csv\n' |
  python -m remediator.casebook advise --file "$book" --job orders --log - \
    --env lab --job-version a --target daily --schema v1 --write-state empty \
    --input-size 80 --as-of 2026-01-03T08:00:00Z --input-ref snapshot03 \
    --producer export --signal "$signal"
rm "$signal"
delivery advise --as-of 2026-01-02T08:30:00Z --json
```

The first question returns `wait_for_delivery` with two case IDs and confirmation
dates. The earlier question holds with one distinct confirmed input. Times default
to now. Supply truthful zoned timestamps for historical events. Replay trusts these
times and cannot detect backdating.

### Recheck the same missing input

Continue in the same shell with the example book above. In a separate
scenario at 08:00 the last observation is
20 minutes old. At 08:05 the operator independently verifies a new snapshot
from the producer ledger and the matching batch manifest. These are two
synthetic observations. Keep both files separate during review.

```sh
stale=$(mktemp)
current=$(mktemp)
cat > "$stale" <<'JSON'
{"job":"orders","producer":"export","env":"lab","target":"daily","schema":"v1",
 "input_ref":"snapshot03","run":"succeeded","complete":true,
 "observed_at":"2026-01-03T07:40:00Z","deadline":"2026-01-03T08:10:00Z"}
JSON
cat > "$current" <<'JSON'
{"job":"orders","producer":"export","env":"lab","target":"daily","schema":"v1",
 "input_ref":"snapshot03","run":"succeeded","complete":true,
 "observed_at":"2026-01-03T08:04:00Z","deadline":"2026-01-03T08:10:00Z"}
JSON
recheck_delivery() {
  delivery advise --input-ref snapshot03 --producer export --as-of "$1" --signal "$2" --json
}
recheck_delivery 2026-01-03T08:00:00Z "$stale"
recheck_delivery 2026-01-03T08:05:00Z "$current"
recheck_delivery 2026-01-03T08:10:00Z "$current"
rm "$stale" "$current" "$book"
```

Read `reason` and `next_checks` in JSON for the same guidance as plain text.
The results are `old_signal`, a wait suggestion, then `deadline_passed`.
In live use omit `--as-of` for the current time. Keep the promised deadline,
job and business partition fixed. Recheck that the input is still absent
and the destination still empty. Stop if the input has arrived. Reconcile
writes if the destination has changed. Rerunning advice never runs the job.

Every invocation is independent. The CLI cannot authenticate the producer,
detect a changed promise across files or resolve contradictory sources. Have
the producer owner reconcile the exact attempt and batch before replacing
disputed evidence. Never select whichever record permits a wait, move the
deadline or edit a stale timestamp. Without a verified replacement keep the
hold and check the transfer receipt with the delivery owner at the deadline.

### Observation contract and limits

* Existing records remain readable. Advice for `source_missing` or any proposed
  `wait_for_delivery` now holds by default without the independent expected
  `--input-ref`, `--producer` and a trusted `--signal` file. Derive the expected
  aliases from the schedule and contract before inspecting the snapshot. Use
  immutable date or partition identifiers unique across reruns of different data.
* Provide exactly the fields above in one UTF-8 JSON object (8192 characters max).
  The producer, consumer job, environment, target, schema and input must match.
  Use a single authoritative run and batch-specific export marker observed
  together within 15 minutes before or at `--as-of`. Use the previously agreed
  delivery deadline, with a time zone on both timestamps. A successful run plus
  boolean true permits considering a wait strictly before the deadline. It
  proves neither delivery nor a correct path. A failed run with false yields
  `check_upstream`, a hold that does not establish absence. Conflicts, stale
  or future observations and other states hold. Omit the signal when sources
  disagree or their timestamps, lineage or authenticity cannot be verified.
  This offline tool cannot detect forged or relabelled observations.
* All advice requires `--write-state empty`. Reconcile partial or unknown writes
  independently. Missing fields appear in JSON `missing` and plain text.
  `delivery_check` identifies a blocking observation or missing signal.
  Exit 0 includes holds. Malformed input files or unsupported logs exit 2.
* `--log PATH` (or `-`) runs offline diagnosis in memory. Only the closed error
  labels for missing file/partition, missing column, type mismatch and dropped
  connection are eligible. Explicit read/write markers map to collect/load.
  Check `from_log` against your labels. Mixed markers or conflicting overrides
  stop the query. Use verified manual fields without `--log` for other taxonomies.
  Job, size, write state, schema and dates never come from the log. The tool
  cannot verify that an excerpt belongs to a particular job or attempt.
* Use a unique case ID per incident and action. Reuse the same input reference
  across attempts on one immutable business snapshot. Different dates can supply
  independent evidence. Count each snapshot once per action. Use consistent size
  units per job, for example expected rows from a manifest.
* Use `record --help` for the fixed action labels. For example, `reconcile_load`
  means accounting for rows already written, and `adapt_schema` means accommodating
  a new input contract. Each is a topic for investigation. Verify today's source,
  destination and partial writes independently.
* Confirm once, only after review, application and a same-input check of keys,
  counts and values. Record `unresolved` when that check failed. Leave unknown
  results unconfirmed. The optional `record --later-success` flag is descriptive
  only. Invalid lines block advice until corrected. Use `check` for line numbers.
* Match job, error code and every context field in the example exactly. Use a
  distinct write state for partial loads. Omit unknown fields instead of supplying
  a shared placeholder. Missing context or size cannot support advice.
* Defaults require two distinct resolved inputs, failures within 90 days and
  input sizes within a factor of three in either direction. See `advise --help`
  for limits. Mixed outcomes for an action or different successful actions cause
  a hold. JSON includes per-action counts, evidence and exclusion counts.

## Replay 30 days of synthetic sales batches

From the repository root with project dependencies installed, run
`python -m examples.casebook_month`. For checks run `python -m pytest -q tests/test_casebook.py`.
The example uses the repository's rule fixture and the actual `rules.choose`
function, without a database. Each day has one failure rotating through Python
file collection, transformation and SQL loading. Both methods get the same incident
and at most one suggestion. The rule uses its supported fields without an upstream
graph. The casebook uses only earlier confirmations. The simulated operator's
answer and the current output are revealed after both picks.

| Method | Candidates | Suggestions | Correct | Wrong | Held |
| --- | ---: | ---: | ---: | ---: | ---: |
| Existing rule | 30 | 10 | 8 | 2 | 20 |
| Previous casebook, either input | 30 | 17 | 16 | 1 | 13 |
| Current, with observations | 30 | 16 | 16 | 0 | 14 |
| Current, without | 30 | 12 | 12 | 0 | 18 |
| Previous, separate sequence, either input | 12 | 8 | 7 | 1 | 4 |
| Current, separate sequence with observations | 12 | 1 | 1 | 0 | 11 |
| Current, separate sequence without | 12 | 0 | 0 | 0 | 12 |

Use `--fresh` for a separate synthetic collector history and `--no-signals`
to remove observations in either run. The previous advisor at `b2f2195`
ignores the new fields. Both receive the same incident sequence and one pick
per day. The separate sequence sacrifices six previously correct waits on
days 4–9 with unusable observations (seven including day 3 without observations).
Holding every incident offers no useful coverage. On the original month without
observations, correct waits on days 7, 10, 16 and 22 are lost.

These are simulated action matches. Escalation counts as holding. A retry gets
credit when the simulated service recovers before the next attempt. No retries
are dispatched. The comparison scores the rule before any safety checks. It
does not measure automatic recovery, operator time or production accuracy.

* Day 7 uses two earlier late deliveries. Days 13 and 14 change the schema.
  On day 14 restoring the old mapping would still leave a missing column.
  Day 19 has ten times the usual volume and day 20 a different job version.
* Days 15 and 24 lose contact after a partial load. The rule suggests retry.
  The new advisor holds both for write reconciliation.
* Day 25 looks like another late file but the source needs restoration. The new
  simulated snapshot shows a failed export without a completion marker. The
  advisor holds for upstream investigation instead of suggesting a wait. By day 28 two actions have worked and it holds.

The operator path is independent of both suggestions. Delivery, service outages
and reviews are simulated. Python really writes and transforms daily CSV files
and loads SQLite in memory. Across the two partial loads, 12 rows were missing.
Appending everything inside a rolled-back comparison produced four duplicate
rows. The fixture has a known committed prefix. Filling only the remainder gave
zero duplicate keys, missing rows or extra rows over all 30 outputs, checked as
multisets of keys and values against each day's independent manifest. Real partial
writes need their own reconciliation.
