"""Compare one closed partition with its independent publication."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from decimal import Context, localcontext
from typing import Callable, Iterable, Mapping

from .bad_records import CSV, Limits, Schema, _Budget, _Hold, _label, _records, _stamp


@dataclass(frozen=True)
class Evidence:
    job: str
    partition: str
    schema_id: str
    run_id: str
    input_version: str
    used_version: str
    output_version: str
    rule: str
    closed: bool = False
    committed: bool = False
    consistent: bool = False

    def __post_init__(self):
        if not all(_label(v) for v in (self.job, self.partition, self.schema_id,
                                       self.run_id, self.input_version, self.used_version,
                                       self.output_version, self.rule)):
            raise ValueError("invalid evidence")
        try:
            part = datetime.fromisoformat(self.partition)
            if self.partition not in (part.date().isoformat(), part.isoformat(timespec="minutes")):
                raise ValueError
            if len(self.partition) != 10 and (len(self.partition) != 22 or part.minute):
                raise ValueError
        except ValueError:
            raise ValueError("invalid partition") from None


@dataclass(frozen=True)
class Audit:
    status: str
    action: str
    evidence: Evidence | None = None
    missing: int = 0
    extra: int = 0
    duplicate: int = 0
    changed: int = 0
    stale: bool = False

    @property
    def affected(self):
        if self.status == "difference" and self.evidence:
            return ((self.evidence.job, self.evidence.partition),)
        return ()


Rows = CSV | Callable[[], Iterable[Mapping]]


def _read(source, schema, budget):
    if isinstance(source, CSV):
        for _, row, errors in _records(source, schema, budget):
            if errors:
                raise _Hold("inspect_records")
            yield row
    else:
        for mapping in source():
            if len(mapping.keys()) != len(schema.names) or set(mapping.keys()) != set(schema.names):
                raise _Hold("inspect_schema")
            row, errors = budget.convert(schema, [mapping[n] for n in schema.names])
            if errors:
                raise _Hold("inspect_records")
            yield row


def _reference(rows, schema, aggregate):
    if aggregate:
        totals = Counter()
        for row in rows:
            totals[row[:-1]] += row[-1]
        return Counter(key + (amount,) for key, amount in totals.items())
    counts = Counter()
    seen = set()
    for row in rows:
        if schema.unique:
            key = schema.key(row)
            if key in seen:
                raise _Hold("inspect_reference_keys")
            seen.add(key)
        counts[row] += 1
    return counts


def _compare(balance, actual, evidence, schema, unique):
    # Consume the publication once. Positive counts are missing exact rows,
    # negative counts are surplus. Keep zeros to recognize excess copies.
    seen = set()
    duplicate = 0
    for row in actual:
        if unique:
            key = schema.key(row)
            duplicate += key in seen
            seen.add(key)
        elif row in balance and balance[row] <= 0:
            duplicate += 1
        balance[row] -= 1

    net = Counter()
    deficit = 0
    for row, count in balance.items():
        if count:
            net[schema.key(row)] += count
            deficit += max(count, 0)
    missing = sum(n for n in net.values() if n > 0)
    extra = -sum(n for n in net.values() if n < 0)
    changed = deficit - missing
    stale = evidence.input_version != evidence.used_version
    if missing or extra or changed or stale:
        return Audit("difference", "review_correction", evidence,
                     missing, extra, duplicate, changed, stale)
    return Audit("match", "none", evidence)


def audit(schema: Schema, reference: Rows, published: Rows,
          observe: Callable[[], Evidence], *, rule: str,
          limits: Limits | None = None) -> Audit:
    """Observe both generations before and after consuming bounded snapshots."""
    evidence = None
    try:
        before = observe()
        if type(before) is not Evidence:
            raise _Hold("verify_inventory")
        evidence = before
        if not all(v is True for v in (before.closed, before.committed, before.consistent)):
            raise _Hold("verify_snapshot")
        if rule not in ("copy", "sum") or before.rule != rule:
            raise _Hold("verify_rule")
        aggregate = rule == "sum"
        if aggregate and (schema.names[:-1] != schema.keys
                          or schema.columns[-1].kind not in ("integer", "decimal")
                          or schema.columns[-1].nullable):
            raise _Hold("verify_sum_schema")
        files = [s for s in (reference, published) if isinstance(s, CSV)]
        stamps = [_stamp(f) for f in files]
        if reference is published or len({s[:2] for s in stamps}) != len(files):
            raise _Hold("verify_independence")
        limits = Limits() if limits is None else limits
        # 64 integral + 64 fractional digits and at most six carry digits.
        with localcontext(Context(prec=140)):
            expected = _reference(_read(reference, schema, _Budget(limits)), schema, aggregate)
            actual = _read(published, schema, _Budget(limits))
            result = _compare(expected, actual, before, schema, aggregate or schema.unique)
        after = observe()
        if (type(after) is not Evidence or before != after
                or not all(v is True for v in (after.closed, after.committed, after.consistent))
                or stamps != [_stamp(f) for f in files]):
            raise _Hold("refresh_snapshot")
        return result
    except _Hold as exc:
        return Audit("unknown", str(exc), evidence)
    except Exception:
        return Audit("unknown", "verify_availability", evidence)
