# Resume a local job after late delivery

Run from the checkout with Python 3.10+ on a POSIX host. No database service is needed.

```sh
REMEDIATOR_ENV_FILE=/dev/null python3 -m examples.history_recovery
REMEDIATOR_ENV_FILE=/dev/null python3 -m unittest discover -s tests -p test_history_recovery.py
```

The [example](../examples/history_recovery.py) simulates human review, runs a real
two-row sum and checks the published bytes before recording a confirmation. On the
next day the empty book and a changed code revision both hold. The matching book
produces a verified total of 6. The month test starts with one reviewed day and
compares 29 further daily retries with and without that case.

## Contract

Use this only for a standalone local job with one immutable input, one absent
output and a trusted pure Python transform. Assign one retry owner. Register the
exact incident and absolute canonical paths from trusted application configuration.
The incident must describe a failed `source_missing` job with proven `empty` writes.
Pin the original aware failure and deadline timestamps. Keep a stable, exclusive
output path per ISO day. Keep files, the journal and SQLite side files in protected
locations without aliases or competing writers. Publication requires hard links.

```python
from remediator.history_recovery import recover

def on_delivery(book, journal, incident, registry, clock):
    reg = registry[incident]
    return recover(book, journal, incident, reg, enabled=True, clock=clock)
```

* Use a trusted, human-maintained [casebook](casebook.md) in record then confirm
  order. Add `producer` and `policy_version` tokens to the case line. Use
  `YYYY-MM-DD:version` as the exact input_ref on both lines and bytes as input_size.
  Bump schema for any input contract change and job_version for any code or
  verifier change. Bump policy_version whenever permissions change. Legacy rows
  missing these dimensions cannot qualify. Keep history stable during a call.
* One earlier reviewed, applied and same-input resolved `wait_for_delivery`
  qualifies within 90 days and a factor of three in size. Confirmation must
  predate or coincide with the current failure. Matching unresolved, unconfirmed,
  contradictory or repeated eligible days block automation. Advice thresholds
  and the advice CLI are unchanged. A confirmation is a trusted attestation.
* A trusted producer must supply the casebook delivery signal as JSON at the
  source path plus `.commit`, with extra field `sha256` for the exact source bytes.
  Require the correct input_ref, producer, job, environment, schema and target,
  successful complete delivery observed since failure within 15 minutes, and
  an open delivery deadline. Missing data holds until a later call.
* Registration.policy must read live authoritative local controls on each call.
  Return None on unknown state or a Permit for that incident only. Require current
  approval for this transform and target, no pause or global stop, confirmed safe
  retry, remaining retries and an elapsed due time. Serialize shared budgets at
  the policy owner. The example policy is synthetic. No scheduler, ledger or
  governor is contacted. Never route a managed retry, escalation or approval
  through this standalone adapter. Keep managed jobs in their normal dispatch
  and rerun guard. No Airflow state changes are made.
* Use bounded, synchronous callbacks with no external effects. Verify business
  correctness against the input before publication and after readback. Deadlines
  gate dispatch and publication. Running Python code cannot be preempted.

## Outcomes

Disabled by default. Inspect Result.state (`held` or `done`), reason and evidence
(case IDs). Checks run before claiming, before the transform and before publication.
Use one durable local SQLite journal across all calls and restarts. The
`history_runs` table pins the incident, input and output digests, evidence and
outcome. The claim covers environment, job, target and partition across versions
and attempts. A held or interrupted claim blocks further work for that stream.
Inspect the files and journal manually before reconciliation. Consumers must
require a done record and matching digest. File existence alone is insufficient.
Automatic results never become casebook evidence.
