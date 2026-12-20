"""Compare one closed partition with its independent publication."""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from decimal import Context, localcontext
from typing import Callable, Iterable, Mapping

from .bad_records import CSV, Schema, _Budget, _Hold, _label, _records, _stamp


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


def _group(source, schema, aggregate=False):
    grouped = defaultdict(Counter)
    for row in _read(source, schema, _Budget()):
        key = schema.key(row)
        if aggregate:
            grouped[key][()] += row[-1]
        else:
            grouped[key][row] += 1
    if aggregate:
        for key, total in grouped.items():
            grouped[key] = Counter({key + (total[()],): 1})
    return grouped


def _compare(expected, actual, evidence, unique):
    missing = extra = duplicate = changed = 0
    for key in expected.keys() | actual.keys():
        want, got = expected.get(key, Counter()), actual.get(key, Counter())
        if unique and want.total() > 1:
            raise _Hold("inspect_reference_keys")
        deficit, surplus = (want - got).total(), got - want
        if unique:
            duplicate += max(0, got.total() - 1)
        else:
            duplicate += sum(n if row in want else n - 1 for row, n in surplus.items())
        # Repeated surplus can also replace a missing
        # value, so report duplicate evidence separately from net excess.
        replacements = min(deficit, surplus.total())
        changed += replacements
        missing += deficit - replacements
        extra += surplus.total() - replacements
    stale = evidence.input_version != evidence.used_version
    if missing or extra or changed or stale:
        return Audit("difference", "review_correction", evidence,
                     missing, extra, duplicate, changed, stale)
    return Audit("match", "none", evidence)


def audit(schema: Schema, reference: Rows, published: Rows,
          observe: Callable[[], Evidence], *, rule: str) -> Audit:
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
        # 64 integral + 64 fractional digits and at most five carry digits.
        with localcontext(Context(prec=140)):
            expected = _group(reference, schema, aggregate)
            actual = _group(published, schema)
        after = observe()
        if (type(after) is not Evidence or before != after
                or not all(v is True for v in (after.closed, after.committed, after.consistent))
                or stamps != [_stamp(f) for f in files]):
            raise _Hold("refresh_snapshot")
        return _compare(expected, actual, before, aggregate or schema.unique)
    except _Hold as exc:
        return Audit("unknown", str(exc), evidence)
    except Exception:
        return Audit("unknown", "verify_availability", evidence)
