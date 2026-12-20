# Checking a publication after a successful run

Run `REMEDIATOR_ENV_FILE=/dev/null python3 -m examples.audit_local` from the repository
root with Python 3.10+. The example creates disposable CSV files and an in-memory
SQLite database. The two library modules use only the standard library and never
write, publish, retry or dispatch work.

## Establish the observation first

Call once per job and scheduled partition. Select a trusted schema, an independent
closed reference and the actual published generation. Supply the complete
partition from each side, including every row and all declared fields. Pin both
using a common transaction or immutable files under a stable version inventory.
An empty iterator must mean a confirmed zero-row result. Raise on a missing page,
query failure or unavailable result. Do not convert such failures into empty data.

```python
from remediator.bad_records import CSV, Column, Schema, inspect_csv, separate_csv
from remediator.data_audit import Evidence, audit

schema = Schema((Column("shop", "text"), Column("sku", "integer"),
                 Column("amount", "decimal")), ("shop", "sku"))
source = CSV("closed", source_path)
output = CSV("published", output_path)

def observe():
    # Read an authoritative inventory maintained independently of the payload.
    item = read_pinned_inventory()
    return Evidence("sales", "2025-03-01", "sales_v3", item.run_id,
                    item.current_input, item.published_from, item.publication,
                    item.rule, closed=item.closed, committed=item.committed,
                    consistent=item.consistent)

result = audit(schema, source, output, observe, rule="copy")
```

The observer must bind job, date or local hour with offset
(`YYYY-MM-DDTHH:00±HH:MM`), schema and rule revision, run, current input,
input actually consumed and output version to the exact readers. Use unique,
non-recycled generation IDs. Mark consistent only when the complete read is
guaranteed coherent. A cached inventory is appropriate only for pinned immutable
snapshots. Metadata and file identity checks across the read detect changes but
cannot prove isolation. Recheck current generations before planning any repair.
Use public opaque identifiers for every label including file aliases and column
names. They may appear in reports. Never derive labels from private filenames or
untrusted headers.

Each side accepts one CSV or a zero-argument function yielding mappings or
`sqlite3.Row` objects with exactly the named fields. Register only reviewed
local readers, observers and pure column checks in application code. They run
with caller permissions, without sandboxing. Use read-only connections with
fixed queries and bound parameters, and trusted regular files in controlled
directories. Never load code, queries, paths or endpoints from row contents,
diagnostics or history. Keep reader allocation, execution time and access bounded.

## Interpret the comparison

* `copy` compares typed row multisets per key. Equal duplicates cancel. For
  `unique=True`, repeated reference keys make a copy unverifiable.
* `sum` groups reference rows by every key and sums one required integer or
  decimal measure. Declare keys in schema order followed by the measure.
  Repeated input keys are expected here. Output keys must be unique. Checks
  apply to both inputs and totals. For other transforms supply independently
  computed expected rows and compare those via a separately attested copy rule.
  Hold if no verified rule exists.
* `match` requires both content and input lineage to agree. `difference`
  reports same-key replacements as `changed`, residual deficits as `missing`
  and residual excess as `extra`. These are minimum counts after exact
  cancellation. `duplicate` overlaps those counts. It measures excess copies
  of known rows or repetitions beyond the first novel row, or repeated keys
  under uniqueness. `stale` means different input IDs, even with equal totals.
  The inventory must establish which version is current.
* `unknown` has no confirmed impact. Follow `action`, refresh evidence or
  inspect malformed inputs before comparing again. Never interpret its zero
  counters as verified equality. Invalid schema or identifier configuration
  raises ValueError during construction.

```python
from remediator.recovery_flow import Correction

for job, part in result.affected:
    if job == reviewed_source:
        candidate = Correction(reviewed_spec, job, (part,), hours=reviewed_hours)
```

Only a difference yields a pair. Use this mapping only if the audited job
is itself the reviewed correction source. Supply the complete reviewed hourly
calendar for hourly inputs and None for daily ones. Review downstream impact,
ownership and generations separately. Existing approval, stop, budget, lease
and uncertain-write gates still govern execution. No audit grants permission.

## Trace records

```python
files = (CSV("east", east_path), CSV("west", west_path))
report = inspect_csv(files, schema)
if report.status == "invalid" and operator_allows_separation:
    partial = separate_csv(files, schema, allow_partial=True)
```

CSV uses UTF-8 with optional BOM, a required exact header in any order, doubled
double quotes and comma, tab, pipe or semicolon as explicitly configured.
A literal `\N` in CSV means NULL even inside quotes. Mappings use None.
Keys cannot be null. Use nullable=True for optional values and allow_empty=True
for empty text. Text is exact. Dates use YYYY-MM-DD or Python date. Numeric
strings use optional sign and ASCII digits with an optional fractional part
for decimals. Use integers, fixed-point text or finite Decimal, never floats.
Each numeric part supports up to 64 digits. A Column check receives a converted
non-null value and must return True for acceptance. Exceptions hold the batch.

Data records start at one after the header. Physical lines start at one including
the header and both ends of a span. Width errors identify a record without
guessing a column. Encoding, header and quoting failures identify a file.
With unique=True all identifiable members of a repeated key share a group number
within the scan. A hold means diagnostics may be incomplete. Only a valid report
covers a fully parsed clean batch, subject to the supplied inventory.

Separation rescans immutable inputs. It requires explicit opt-in, rejects every
duplicate group member and checks accepted plus rejected against input count.
Uncertain boundaries, width errors, scan failures and clean batches yield hold
and no rows. An incomplete result contains sensitive typed tuples in schema
order, even when the accepted set is empty. Never log or serialize Partial or
input descriptors. Keep partial rows isolated from completed publications.

By default each audit side or whole inspection batch is limited to 8 MiB of CSV bytes
or rendered mapping values, 50,000 data records and 250,000 declared cells.
Schemas allow 128 fields, inspection allows 128 files, CSV parsing allows
1,024 fields per record and individual values allow 64,000 characters.
Exceeding limits holds the operation. Memory includes decoded data, typed
groups and diagnostics. Split larger workloads at independently sealed
partition boundaries without splitting a key group.

## Larger closed batches

Choose a budget in trusted application code before the read. Omitted dimensions
keep their defaults. Only positive integers are accepted, up to 250,000 rows,
1,000,000 cells, 32 MiB and 2,048 files. Invalid settings raise ValueError.
The file count applies to inspection and separation. Each audit reader has its
own row, byte and cell allowance. Inspection shares all four limits across files.

```python
from remediator.bad_records import Limits

result = audit(schema, source, output, observe, rule="copy",
               limits=Limits(rows=100_000, cells=300_000))
report = inspect_csv(files, schema, limits=Limits(files=500))
```

Pass the same limits to any explicitly approved separate_csv call. Exceeding
the budget returns unknown for comparison or hold for inspection and separation.
Do not act on partial counts. Increasing a limit does not establish consistency.

Comparison tracks signed counts of distinct typed rows and nets unmatched
counts by key. Files are decoded individually in memory. Duplicate detection
retains keys across files. Limits bound input size, not process memory or CPU.
Allow additional space for Python objects, issues and optional separated rows.

Run `python3 -m examples.audit_scale missing` on macOS or Linux for an isolated
synthetic 100,000 versus 90,000 row comparison. Other cases are replace, swap,
row_limit, date, duplicate and file_limit. Each reports API wall time excluding
setup and process peak resident memory including setup.
