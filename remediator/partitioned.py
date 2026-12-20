"""Stage a separately authorized, one-to-one recovery. See docs/partitioned.md."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable


class Blocked(Exception):
    """The whole batch is withheld."""


Record = list | tuple | dict


def _copy(value):
    """Detach even nested values without relying on user-defined copy hooks."""
    if type(value) in (list, tuple):
        return type(value)(_copy(item) for item in value)
    if type(value) is dict and all(type(name) in (str, int) for name in value):
        return {name: _copy(item) for name, item in value.items()}
    if value is None or type(value) in (int, str, bool):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise Blocked("unsupported record value")


def _unchanged(before, after):
    if type(before) is not type(after):
        return False
    if type(before) is dict:
        return _unchanged(list(before.items()), list(after.items()))
    if type(before) in (list, tuple):
        return len(before) == len(after) and all(
            _unchanged(a, b) for a, b in zip(before, after))
    # _copy shares only immutable leaves. Equality alone conflates True, 1 and 1.0.
    return before is after


def _index(rows, key, limit):
    indexed = {}
    for row in rows:
        # Read at most one excess record, even from an unbounded iterator.
        if len(indexed) == limit:
            raise Blocked("too many rows")
        if type(row) not in (list, tuple, dict):
            raise Blocked("invalid record")
        identity = row[key]
        if type(identity) is not int and not (type(identity) is str and identity.strip()):
            raise Blocked("invalid row key")
        if identity in indexed:
            raise Blocked("duplicate row key")
        indexed[identity] = _copy(row)
    return indexed


def _authorize(authorize):
    if authorize() is not True:
        raise Blocked("recovery not authorized")


def recover(rows: Iterable[Record], *, chunk_size: int, max_chunks: int,
            process: Callable[[list[Record]], Iterable[Record]],
            verify: Callable[[list[Record], list[Record]], bool],
            authorize: Callable[[], bool], key: int | str = 0) -> list[Record]:
    """Return verified records in source order or raise Blocked. Never publish."""
    if any(type(n) is not int or n <= 0 for n in (chunk_size, max_chunks)):
        raise Blocked("invalid chunk limits")
    if type(key) is not int and not (type(key) is str and key.strip()):
        raise Blocked("invalid key selector")
    if not all(callable(fn) for fn in (process, verify, authorize)):
        raise Blocked("missing recovery callback")

    try:
        _authorize(authorize)
        source = _index(rows, key, chunk_size * max_chunks)
        if not source:
            raise Blocked("empty source")
        keys = list(source)
        staged = []
        for start in range(0, len(keys), chunk_size):
            _authorize(authorize)
            ids = keys[start:start + chunk_size]
            chunk = [source[k] for k in ids]
            output = _index(process(_copy(chunk)), key, len(ids))
            if output.keys() != set(ids):
                raise Blocked("output keys differ from source")
            ordered = [output[k] for k in ids]
            # Neither callback may retain a reference to a staged record.
            inputs, results = _copy(chunk), _copy(ordered)
            if (verify(inputs, results) is not True or not _unchanged(chunk, inputs)
                    or not _unchanged(ordered, results)):
                raise Blocked("unverified values")
            staged.extend(ordered)
        _authorize(authorize)
        return staged
    except Blocked:
        raise
    except Exception:
        raise Blocked("could not read or verify batch") from None
