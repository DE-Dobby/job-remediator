# Trace active partition failures

Run `REMEDIATOR_ENV_FILE=/dev/null python3 -B -m examples.failure_trace` from
the repository root. The [example](../examples/failure_trace.py) groups a SQL
missing-table symptom and a blocked file export under a Python HTTP 429 failure.
It needs only the standard library.

```python
from remediator.failure_trace import trace

if result["status"] == "planned":  # from reprocessing_plan.plan
    report = trace(result["steps"], observations, version="batch-7", as_of=120)
```

Supply the full reviewed graph for the incident. Each step has a job,
partition (YYYY-MM, YYYY-MM-DD or YYYY-MM-DDTHH in the business calendar)
and explicit requires list of job/partition references. An empty list asserts
a source. Each step and reference independently defaults to the supplied
version. Set version explicitly on each differing generation. Cross-date
edges must be declared, including rolling windows. The tracer trusts those
mappings and cannot detect an omitted edge in an otherwise valid list.
A plan can omit unchanged inputs. Supply their successful observations or
include their own steps to investigate failures beyond that boundary.

Each observation is a dictionary like
`{"job":"fetch","partition":"2026-03-07","version":"batch-7","attempt":1,"at":100,"state":"failed","kind":"local","code":"HTTP_429"}`.
Use nonnegative integer times on one clock. Optional seen_at defaults to at.
Only evidence received through as_of counts. Use monotonically increasing
integer attempts per work identity across reruns, including scheduler resets.
Supply one terminal snapshot per attempt. Identical duplicates collapse.
A conflicting latest attempt or inverted chronology stops attribution.
A newer success clears the active failure. Older downstream symptoms
then require fresh checks. For historical diagnosis replay with the earlier cutoff.

* Map Airflow upstream_failed directly. For failed use optional kind input
  for a classified input symptom or local for a confirmed job-local error.
  Pass a short sanitized diagnostic code, never raw logs. Without classification,
  a failed step with all inputs successful or no inputs is a candidate.
  A failed step with failed parents stays ambiguous.
* Map success, skipped and not_arrived explicitly. Skips and absent data
  stop tracing. Missing observations alone cannot establish non-arrival.
* Use one alert candidate per groups entry. Each contains root, evidence,
  affected work with one witness path per destination, and all contributing
  edges for alternate routes. Shared destinations can appear under multiple
  roots. Independent failures remain separate even with identical codes.
* Review order lists each candidate or observed symptom once in dependency
  order. Inspect stops for held branches, including parallel inputs and
  their evidence in matching order. Partial reports retain independent
  findings. Status unknown indicates invalid input. Complete only describes
  the supplied graph and observations.

This function performs no I/O or mutation of scheduler state. No output,
including held=false, grants permission. After resolving causes, refresh
observations, verify all input versions and outputs, and check whether work
remains necessary. Keep the original reviewed steps and normal recovery
controls, including approval, pause, budget, global stop, duplicate-write
protection and last-moment rechecks. Never pass the review order as retry steps.
