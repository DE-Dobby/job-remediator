# Planning partition repairs

From the checkout, with Python 3.10+ and an IANA time zone database, run

```sh
python3 -m remediator.reprocessing_plan examples/reprocessing/sales.json orders 2023-12-15 --mode corrected
python3 -m remediator.reprocessing_plan examples/reprocessing/dashboard.json orders 2023-12-31 --mode recollect --json
python3 -m remediator.reprocessing_plan examples/reprocessing/dashboard.json orders 2023-12-30..2024-01-01 2024-02-29 --mode corrected
```

With [sales](../examples/reprocessing/sales.json), the December 15 order partition
is already fixed. Recompute only `daily_sales[2023-12-15]` followed by
`monthly_sales[2023-12]`. The other 30 days feed the monthly total unchanged.
Users and their statistics are unaffected.

[Dashboard](../examples/reprocessing/dashboard.json) adds a trailing sum and a
join. The second command includes collecting the bad December 31 orders again,
then daily sales for that date and December sales. Both `last7` and `dashboard`
change from December 31 through January 6 inclusive. January sales have no
dependency on December daily sales. The dashboard also needs existing user
statistics for each affected day. Removing `--json` shows the numbered causal
edges and input counts.

## Declaration and calendar

Supply a complete, trusted, local JSON snapshot for the scope under review.
Use stable job aliases for individual tasks with one partitioned result each.
The [existing graph](ontology.md) records observed dependencies without these
partition mappings. The planner keeps the `depends_on` direction (consumer to
parents) and takes the rule per parent explicitly. It never loads the ledger,
infers dependencies from a failed run or changes `config/job_outputs.yaml`.
Missing edges in the snapshot cannot be detected. Only declared jobs participate.

* `timezone` and `day_start` define the shared business calendar. Pass preassigned
  business dates, never instants. For Asia/Seoul and 04:00, December 16 at 03:59
  belongs to December 15. The next day starts at 04:00 inclusive. Upstream must
  resolve any daylight-saving ambiguity. All calendar dates count, including
  weekends. Mixed calendars and holiday shifts are unsupported.
* `available_from` through `as_of` are inclusive business dates of available
  history through the last complete day. Assume existing direct inputs are
  available over this interval. No partial months or truncated rolling windows
  are planned. Even a single required day outside the interval invalidates
  the whole plan, including future rolling outputs beyond the horizon.
* Each entry in `jobs` has `grain` equal to `day` or `month` and a `depends_on`
  object. Empty parents declare a daily source. Each parent maps to `"same"`
  for equal grains, `"month"` for daily inputs to a full calendar month,
  or `{"rolling": 7}` for daily inputs ending on each output date. The positive
  integer window includes that date. A changed day affects itself through
  the next N−1 days. Downstream jobs union the effects from all parents.
* Choose one source and one mode per call. Multiple dates and inclusive
  `start..end` periods are combined before propagation. `recollect` includes
  source partitions as steps. `corrected` uses their new contents as inputs.

## Integration

```python
from remediator.reprocessing_plan import load_spec, plan

result = plan(load_spec("examples/reprocessing/sales.json"),
              "orders", ["2023-12-15"], "corrected")
```

`load_spec` rejects duplicate JSON keys and raises on read or parse errors.
The CLI reports these and invalid plans (including cycles, unknown parents,
bad mappings and unavailable dates) as `unknown` with a reason, empty `steps`
and exit 2. CLI syntax errors use argparse diagnostics. Success exits 0 with
`planned` or `no_impact` (e.g. a corrected source without consumers).
Successful results include the calendar, source dates and unaffected jobs.

Each topologically ordered step appears once per `(job, partition)`. A partition
is YYYY-MM-DD or YYYY-MM. `requires` lists **all** direct inputs as objects with
`job` and `partition`, including existing inputs outside the repair set.
`causes` is the affected subset. `action` labels recollection or recomputation.
Only steps are repair candidates. The planner expands dates and dependencies
in memory, so use bounded snapshots and periods.

This is advisory. It issues no clear, retry or dispatch. A separate executor
must use its own trusted registration, verify fresh input versions and readiness,
and enforce [re-run safety](rerun-safety.md) and dispatch checks. Never interpret
plan fields, logs or signals as commands or authorization.

## Reproduce the comparison

```sh
python3 -m unittest discover -s tests -p test_reprocessing_plan.py
python3 -m examples.reprocessing.verify
```

The [fixture](../examples/reprocessing/verify.py) uses in-memory SQLite and
122 synthetic days. Independent SQL full results before and after each change
define the changed keys (excluding already corrected inputs). Python replaces
only planned partitions using their listed inputs, then compares the complete
724-key result and values. No scheduler runs.

For positive corrections, December 15 and December 31 each require 16 dashboard
example steps when corrected or 17 with recollection. The overlapping year-end
range plus leap day requires 39 or 43. All six comparisons have zero misses,
extra keys, duplicates or unnecessary runs. The cancellation control adds 17
on December 20 and subtracts 17 the next day. Only 7 keys change across 19
planned replacements. The monthly sum, six overlapping windows and five
dashboard values remain equal. All final values match, with 12 unnecessary
replacements and zero duplicates. A dependency-only plan can predict which
partitions read changed inputs but cannot infer value cancellation.
