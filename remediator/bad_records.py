"""Bounded, read-only validation of local CSV batches and typed rows."""
from __future__ import annotations

import csv
import io
import re
import stat
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Callable

MAX_BYTES = 8 * 1024 * 1024
MAX_ROWS = 50_000
MAX_CELLS = 250_000
MAX_FILES = 128
MAX_FIELD = 64_000


@dataclass(frozen=True)
class Limits:
    """Per audit side or per inspection batch. Only trusted callers set limits."""
    rows: int = field(default_factory=lambda: MAX_ROWS)
    cells: int = field(default_factory=lambda: MAX_CELLS)
    bytes: int = field(default_factory=lambda: MAX_BYTES)
    files: int = field(default_factory=lambda: MAX_FILES)

    def __post_init__(self):
        for value, ceiling in ((self.rows, 250_000), (self.cells, 1_000_000),
                               (self.bytes, 32 * 1024 * 1024), (self.files, 2048)):
            if type(value) is not int or not 1 <= value <= ceiling:
                raise ValueError("invalid resource limit")


def _label(value):
    return isinstance(value, str) and re.fullmatch(r"[\w.:+-]{1,128}", value)


@dataclass(frozen=True)
class Column:
    name: str
    kind: str
    nullable: bool = False
    allow_empty: bool = False
    check: Callable[[object], bool] | None = field(default=None, repr=False)


@dataclass(frozen=True)
class Schema:
    columns: tuple[Column, ...]
    keys: tuple[str, ...]
    unique: bool = False

    def __post_init__(self):
        if (not self.keys or len(set(self.keys)) != len(self.keys)
                or not set(self.keys) <= set(self.names)
                or len(set(self.names)) != len(self.names) or len(self.names) > 128
                or any(not _label(c.name) or c.kind not in ("text", "integer", "decimal", "date")
                       or (c.name in self.keys and c.nullable)
                       or (c.allow_empty and c.kind != "text")
                       or (c.check is not None and not callable(c.check)) for c in self.columns)):
            raise ValueError("invalid schema")

    @property
    def names(self):
        return tuple(c.name for c in self.columns)

    def key(self, row):
        lookup = dict(zip(self.names, row))
        return tuple(lookup[k] for k in self.keys)


@dataclass(frozen=True)
class CSV:
    alias: str
    path: Path = field(repr=False)
    delimiter: str = ","

    def __post_init__(self):
        if not _label(self.alias) or self.delimiter not in (",", ";", "\t", "|"):
            raise ValueError("invalid CSV configuration")


@dataclass(frozen=True)
class Location:
    alias: str
    record: int | None = None
    first: int | None = None
    last: int | None = None


@dataclass(frozen=True)
class Issue:
    location: Location
    reason: str
    columns: tuple[str, ...] = ()
    group: int | None = None


@dataclass(frozen=True)
class Report:
    status: str
    issues: tuple[Issue, ...]
    records: int | None
    rejected: int | None


@dataclass(frozen=True)
class Partial:
    report: Report
    rows: tuple[tuple, ...] = field(repr=False)


class _Hold(Exception):
    pass


def _parse(c, raw, csv_input):
    if raw is None or (csv_input and raw == r"\N"):
        if c.nullable:
            return None
        raise ValueError("required")
    if raw == "" and not c.allow_empty:
        raise ValueError("required")
    if c.kind == "text" and type(raw) is str:
        return raw
    if c.kind == "date":
        if type(raw) is date:
            return raw
        if type(raw) is str and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", raw):
            try:
                return date.fromisoformat(raw)
            except ValueError:
                pass
    if c.kind == "integer" and re.fullmatch(r"[+-]?[0-9]{1,64}", str(raw)):
        return int(raw)
    if c.kind == "decimal" and type(raw) is Decimal:
        if raw.adjusted() < 64 and raw.as_tuple().exponent >= -64:
            return raw
        raise ValueError("decimal")
    if c.kind == "decimal" and re.fullmatch(r"[+-]?[0-9]{1,64}(?:\.[0-9]{1,64})?", str(raw)):
        return Decimal(raw)
    raise ValueError(c.kind)


@dataclass
class _Budget:
    limits: Limits
    remaining: int = field(init=False)
    rows: int = 0
    cells: int = 0

    def __post_init__(self):
        if type(self.limits) is not Limits:
            raise ValueError("expected Limits")
        self.remaining = self.limits.bytes

    def convert(self, schema, values, csv_input=False):
        self.rows += 1
        self.cells += len(schema.columns)
        if self.rows > self.limits.rows or self.cells > self.limits.cells:
            raise _Hold("limit")
        if len(values) != len(schema.columns):
            return (), [((), "width")]
        row, errors = [], []
        for c, raw in zip(schema.columns, values):
            if type(raw) not in (type(None), str, int, Decimal, date):
                raise _Hold("storage_type")
            if type(raw) is Decimal and not raw.is_finite():
                raise _Hold("storage_type")
            if type(raw) is str and len(raw) > MAX_FIELD:
                raise _Hold("limit")
            if not csv_input:
                self.remaining -= len(str(raw).encode())
                if self.remaining < 0:
                    raise _Hold("limit")
            try:
                value = _parse(c, raw, csv_input)
            except ValueError as exc:
                errors.append(((c.name,), str(exc)))
                row.append(None)
                continue
            row.append(value)
            if c.check is not None and value is not None:
                try:
                    valid = c.check(value)
                except Exception:
                    raise _Hold("validator") from None
                if valid is not True:
                    errors.append(((c.name,), "rule"))
        return tuple(row), errors


def _check_quotes(text, delimiter):
    # csv.reader(strict=True) still accepts quotes inside unquoted fields.
    state = "start"
    fields = 1
    for ch in text:
        if state == "quoted":
            if ch == '"':
                state = "closed"
        elif ch == '"':
            if state == "plain":
                raise _Hold("quoting")
            state = "quoted"
        elif ch in (delimiter, "\r", "\n"):
            fields = fields + 1 if ch == delimiter else 1
            if fields > 1024:
                raise _Hold("limit")
            state = "start"
        elif state == "closed":
            raise _Hold("quoting")
        else:
            state = "plain"
    if state == "quoted":
        raise _Hold("quoting")


def _stamp(source):
    st = Path(source.path).stat()
    if not stat.S_ISREG(st.st_mode):
        raise _Hold("unavailable")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _records(source, schema, budget):
    with Path(source.path).open("rb") as stream:
        data = stream.read(budget.remaining + 1)
    budget.remaining -= len(data)
    if budget.remaining < 0:
        raise _Hold("limit")
    try:
        text = data.decode("utf-8-sig")
    except UnicodeError:
        raise _Hold("encoding") from None
    _check_quotes(text, source.delimiter)
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=source.delimiter, strict=True)
    try:
        header = next(reader, [])
        if len(header) != len(schema.names) or set(header) != set(schema.names):
            raise _Hold("header_or_delimiter")
        order = [header.index(n) for n in schema.names]
        start = reader.line_num + 1
        for number, fields in enumerate(reader, 1):
            pos = Location(source.alias, number, start, reader.line_num)
            start = reader.line_num + 1
            if len(fields) == len(order):
                fields = [fields[i] for i in order]
            yield pos, *budget.convert(schema, fields, True)
    except csv.Error:
        raise _Hold("csv_or_limit") from None


def _scan(files, schema, separate, limits):
    budget = _Budget(Limits() if limits is None else limits)
    issues, accepted, seen, groups = [], {}, {}, {}
    rejected = set()
    current = Location("batch")
    try:
        if len(files) > budget.limits.files:
            raise _Hold("limit")
        if not files or len({f.alias for f in files}) != len(files):
            raise _Hold("inventory")
        stamps, identities = [], set()
        for source in files:
            current = Location(source.alias)
            stamp = _stamp(source)
            if stamp[:2] in identities:
                raise _Hold("inventory")
            identities.add(stamp[:2])
            stamps.append(stamp)
        for source in files:
            current = Location(source.alias)
            for pos, row, errors in _records(source, schema, budget):
                for columns, reason in errors:
                    issues.append(Issue(pos, reason, columns))
                    rejected.add(pos)
                if schema.unique and row and None not in (key := schema.key(row)):
                    if key in seen:
                        if key not in groups:
                            groups[key] = len(groups) + 1
                            issues.append(Issue(seen[key], "duplicate", schema.keys, groups[key]))
                        issues.append(Issue(pos, "duplicate", schema.keys, groups[key]))
                        rejected.update((seen[key], pos))
                    else:
                        seen[key] = pos
                if separate:
                    accepted[pos] = row
        for source, stamp in zip(files, stamps):
            current = Location(source.alias)
            if _stamp(source) != stamp:
                raise _Hold("changed")
    except (_Hold, OSError, ValueError) as exc:
        reason = str(exc) if isinstance(exc, _Hold) else "unavailable"
        return Report("hold", tuple(issues + [Issue(current, reason)]), None, None), ()
    rows = tuple(row for pos, row in accepted.items() if pos not in rejected)
    if separate and len(rows) + len(rejected) != budget.rows:
        return Report("hold", (Issue(Location("batch"), "accounting"),), None, None), ()
    return Report("invalid" if issues else "valid", tuple(issues), budget.rows, len(rejected)), rows


def inspect_csv(files: tuple[CSV, ...], schema: Schema, *,
                limits: Limits | None = None) -> Report:
    return _scan(files, schema, False, limits)[0]


def separate_csv(files: tuple[CSV, ...], schema: Schema, *, allow_partial=False,
                 limits: Limits | None = None) -> Partial:
    """Explicit sensitive output, never a completed publication."""
    if allow_partial is not True:
        raise PermissionError("partial output disabled")
    report, rows = _scan(files, schema, True, limits)
    if report.status != "invalid" or any(i.reason == "width" for i in report.issues):
        return Partial(Report("hold", report.issues, report.records, report.rejected), ())
    return Partial(Report("incomplete", report.issues, report.records, report.rejected), rows)
