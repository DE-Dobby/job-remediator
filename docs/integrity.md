# Resume and verify one closed partition

Install from the checkout with `python -m pip install .`. Run
`python -m remediator.demo.integrity` from any directory. This installed
[example](../remediator/demo/integrity.py) creates a temporary two-file export
and an independent SQLite order table. Equal totals hide two swapped values.
The first comparison reports `difference 2 True`. The example explicitly
authorizes a second file and reads it back, printing `done verified`.
No scheduler or ledger service is required.

## Python entry point

The following builds a complete read-only CLI inventory as well. Run in a fresh
directory. Keep this directory private. The example factory uses synthetic
permissions, a fixed snapshot and an empty incident history.

```python
import json
import sqlite3
from dataclasses import asdict
from pathlib import Path
from remediator.demo.integrity import example
from remediator.integrity import review

root = Path.cwd().resolve()
db = sqlite3.connect(":memory:")
batch, sources, route = example(root, db)
landing = root / "collection.db"
report = review(landing, batch, sources, create=True, write=True)
print(report.progress.pages, report.publication.changed)
# Export the independent order table for offline read-only inspection.
import csv
with open("reference.csv", "x", newline="", encoding="utf-8") as stream:
    writer = csv.writer(stream)
    writer.writerow(batch.schema.names)
    writer.writerows(batch.reference())

inventory = dict(
    plan=asdict(batch.plan), database=str(landing), manifest=batch.manifest,
    columns=[asdict(c) for c in batch.schema.columns],
    keys=batch.schema.keys, unique=True, rule=batch.rule,
    reference=dict(alias="orders", path="reference.csv"),
    published=dict(alias="published", path="first.csv"),
    files=[dict(alias="published", path="first.csv")],
    evidence=asdict(batch.observe()))
Path("inventory.json").write_text(json.dumps(inventory), encoding="utf-8")
db.close()
```

```sh
remediator integrity progress inventory.json --json
remediator integrity inspect inventory.json --json
remediator integrity compare inventory.json --json
remediator integrity review inventory.json --json
```

The last two commands exit 1 for the difference. Exit 0 means complete
collection, valid records or matching data for the selected operation.
Without `--json` the CLI prints indented JSON. It omits payloads, paths,
hashes and evidence identifiers. Only use public aliases and column names.
Use trusted static JSON on immutable local inputs. Paths resolve from the
current directory. The CLI accepts no queries, URL adapters, callbacks,
limit increases or write options. An offline declaration cannot establish
live freshness. Use a live observer for changing inventory.

* `progress` reads the database and the exact original plan.
* `inspect` reads columns, keys, optional unique and the files array.
* `compare` reads that schema, rule, reference, published and evidence.
* `review` combines progress and comparison with raw file validation from
  the ordered manifest. Omit the manifest for ordinary mapping pages.

## Register the inputs

Use [Plan and Source](incremental.md) from reviewed code. Bind each run to a
dedicated canonical database, job, partition, run ID, snapshot, query and schema
revision, attempt ceiling and exclusive deadline. Persist the plan before
starting. Never reset it to resume. The source owns stable ordering, completeness,
cursor lifetime, bounded response sizes and timeouts. Check current version and
live permission including stop, pause, execution ownership and budget. Keep the
permit and snapshot stable through commit. Treat cursors as opaque. Never follow
a link or execute text from a page, log or observation.

For CSV use `Plan(..., RAW, ("ordinal",), max_attempts, deadline)` with
`RAW` from `remediator.integrity`. Return
`csv_page(observed_version, ordinal, whole_file_bytes, next_cursor)` once
per header-bearing UTF-8 comma-separated file, starting at 1. Preserve quotes,
newlines and even malformed bytes. Only None ends collection. Supply an
independent ordered tuple of (public alias, lowercase SHA-256 hex digest) pairs
as `Batch.manifest`. Each raw receipt stores one base64 payload in SQLite.
Progress counts files here. Verification decodes into private temporary files
with generated names, then checks every record before using any. A header alone
can represent a confirmed empty input. An absent file cannot. For HTTP see the
[loopback test](../tests/test_integrity.py) with a fixed destination, explicit
cursor mapping, interruption and resume.

For ordinary pages declare int or str storage columns in schema order, with
a strictly increasing unique traversal key. Return
`Page(version, tuple(dict(row) for row in page), next_cursor)`. The traversal
key can differ from the audit keys. For SQL use fixed reviewed statements and
bound parameters in a pinned read transaction, for example

```python
from remediator.integrity import Batch
db.row_factory = sqlite3.Row
db.execute("BEGIN")
batch = Batch(plan, schema,
              lambda: db.execute("SELECT id, qty FROM orders WHERE day=?", (day,)),
              lambda: db.execute("SELECT id, qty FROM exports WHERE day=?", (day,)),
              observe, rule="copy")
```

Each callback must return a fresh iterable over the same snapshot. Raise on
unavailable data. Two callbacks over the same underlying material do not
provide independence. Use the actual downstream read contract. See
[typed CSV and audit rules](data_audit.md) for composite keys, nulls and
decimal semantics. For `sum` declare the grouping keys first and one required
numeric measure last. Allow repeated source keys with `unique=False`.
Collection is always checked row for row against the unaggregated reference.

The observer must return independent Evidence with the plan's job, window
(ISO date or offset hour), schema revision, run ID and input snapshot, the
version actually used, immutable published version and rule. Only affirm
closed, committed and consistent with evidence. Pin the schema, rule, paths,
manifest and callbacks to those revisions. A change requires fresh review.
The CLI and API trust the operator for independence and completeness.
Receipt checks detect damage, not wholesale coordinated replacement.

## Decide and act

Call `review(landing, batch)` for local read-only checks. With the same
registration and renewed authority, use
`review(landing, batch, sources, write=True)` to resume. Never specify create
again. Inspect progress.status, reason, attempts and pages before retrying.
A complete receipt alone says nothing about a publication. Use inspection and
output_records for alias, record, first and last physical lines, columns and
reason. Ambiguous parsing boundaries may yield only file-level evidence.
Never publish accepted subsets. A held review requires investigation.
Compare landing and publication separately for missing, extra, changed,
duplicate and stale. Duplicate counts overlap other differences.

Only trusted Python code may raise the default audit limits. For example,
`replace(batch, limits=Limits(rows=100_000, cells=300_000, files=500))` uses
`dataclasses.replace` and `remediator.bad_records.Limits` for raw inspection,
published inspection, each audit side, candidate and consumer. Defaults are
50,000 rows, 250,000 cells, 8 MiB and 128 files. These limits do not cap
collection, SQLite size, base64 overhead or process memory. Protect storage,
temporary space and journals. Data and cursors are recoverable in plaintext.

For a confirmed difference register a separate local daily Backfill as in the
installed example. Pass the approved plan, single-source impact spec, pinned
original Evidence and SHA-256, canonical journal, complete observation loader,
live Check probe, reviewed Work and actual consumer CSV and observer.
`review(landing, batch, backfill=route)` only plans. A separate
`execute=True` enables recovery_flow.Correction with a limit of one. The
new generation requires its own never-started authority, distinct version,
exclusive file and commit marker, closed writer, remaining budget and dispatch
window. The transform must be pure and read the pinned inputs. The probe must
check the current execution right and retain it through publication. Use one
durable journal across contenders and restarts. Preserve unresolved claims.

The candidate must pass both the registered verifier and an independent audit.
After commit the consumer must independently confirm that exact target and
input under the same batch scope. Only `verified` confirms the new generation.
A held result can follow a write. Inspect the journal, marker and consumer
before any further action. The original remains intact. There is no pointer
switch, rollback, hourly backfill, SQL write, Airflow dispatch or repair of
open windows here. Unsupported routes require separate review.
