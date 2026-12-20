# Testing a batch under interruption

Use synthetic inputs and trusted test-only adapters. A passing run grants no
permission to retry a production job. This runner never discovers jobs, consults
a scheduler or accepts an existing target. Each case gets a new temporary
directory, a scope manifest and separate spawned Python processes for setup,
execution and consumer reads. Processes inherit the environment and host access.
This is **not a security sandbox**. Keep adapters offline, restrict all I/O to
the supplied directory and never launch descendant processes.

## Run the examples

From the project root, in a clean Python 3.10+ virtual environment, run

```sh
export REMEDIATOR_ENV_FILE=/dev/null
python -m pip install '.[test]'
python -m examples.recovery_testing
python -m pytest -q tests/test_recovery_testing.py
python -m pytest --strict-markers -p remediator.pytest_recovery examples/recovery_markers.py -k 'not negative_control'
python -m pytest --strict-markers -p remediator.pytest_recovery examples/recovery_markers.py -k negative_control
```

The final command intentionally exits 1 for duplicate CSV rows. Load the
plugin explicitly with `-p` and use strict markers so a forgotten plugin
cannot silently skip checks. The hook runs each marked adapter before the
ordinary test body. A failed check fails the test. Unmarked tests run normally.

```python
import pytest
from examples.recovery_testing import example

@pytest.mark.recovery(example("sqlite"), timeout=10)
def test_daily():
    pass
```

The Python API works without pytest. The examples live in the checkout.
Use an importable module and guard the entry point for multiprocessing.

```python
from examples.recovery_testing import example
from remediator.recovery_testing import check_recovery

if __name__ == "__main__":
    report = check_recovery(example("csv"), timeout=10)
    print(report.as_dict())
    report.assert_passed()
```

## Supply an Adapter

See [the SQLite and CSV implementations](../remediator/recovery_fixture.py).
Pass pickleable data and module-level functions. Use small synthetic fixtures.

* `Scope(job, partition, input_version, revision)` identifies the job, ISO
  YYYY-MM-DD date, immutable input and code/rule version. Reuse this identity
  on restart. The runner writes it to `scope.json` under the temporary root.
* `inputs` is a complete tuple of synthetic rows. Keep an independent
  manifest to validate completeness. The omission probe removes the last row.
* `initialize(root, scope)` creates an empty dedicated target.
* `run(root, scope, rows, observer)` consumes the supplied tuple and calls
  `observer("collecting")` during collection, `observer("before_commit")`
  immediately before publication and `observer("after_commit")` immediately
  after durable commit, before any separate completion record. Instrument
  actual boundaries only. Reject incomplete input without publication, returning
  normally for this expected rejection. Translate only known rejection exceptions.
  Return values are ignored. Unexpected exceptions fail the case.
* `read(root, scope)` independently reads all consumer-visible rows, including
  duplicates, and returns `Snapshot(rows, writes)`. Encode each row as a pair
  of strings with a nonempty key and a canonical value including version.
  Use an empty tuple for confirmed absence. Raise on uncertain state.
* `expected` is an independent Snapshot with unique keys, derived from
  the fixture specification. Include the expected number of durable publications
  when measurable. Supply `None` on both sides if unavailable. The report sets
  `writes_observable` to false. Identical rewrites then go undetected.
  The SQL example counts
  publication records, not physical I/O. An optional `invariant(snapshot)`
  must return True for every final consumer snapshot.

For an empty expected result require a positive count. When inputs are empty,
the missing_row case has a skipped reason and no actual observation. A pass
covers only executed cases. Pytest records omissions and unobservable counts
in user properties. Both CSV fixtures create temporary evidence files after
successful publication and before the crash hook. Failed attempts create none.
This test-only evidence cannot cover a real crash between publication and
recording. For a partial commit supply Adapter.after_commit with the exact
visible target-qualified rows and count. The final oracle still applies after
restart. See the [installed integration example](daily.md).

## What a pass establishes

The normal run must match the oracle. Each other case must match both the
oracle and the valid baseline, including multiplicity and any publication count.
The report retains observed rows, intermediate states and case errors. Invalid
configuration raises before execution.

| Case | Evidence required before retry |
| --- | --- |
| repeat | One complete publication |
| collecting, before_commit | Abrupt exit at the specified hook and empty target |
| after_commit | Abrupt exit at the hook and declared intermediate state (default complete) |
| lost_response | Exit after the adapter returns, before returning success to the parent, with complete target |
| missing_row | Truncated input leaves the target empty |
| concurrent | Two processes start together at a barrier and both finish. No retry. |

Crash probes use `os._exit` at the first matching hook. Retries use the full
input in a fresh process. A missed hook, failed read or timeout fails the
case. The finite timeout applies separately to each phase, including the pair
of concurrent workers. The parent kills and joins remaining workers and
removes temporary targets. Standard process startup and cleanup overhead
is additional. The barrier exercises one scheduling order per invocation.
These tests model process loss on a local filesystem. They cannot establish
power-loss durability, arbitrary race coverage or that an adapter supplied
truthful instrumentation and an independent oracle.
