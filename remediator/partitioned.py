"""Stage a separately authorized, one-to-one recovery. See docs/partitioned.md.

Two entry points, both for an independent per-row calculation and nothing else:

    recover(...)         the whole source is validated first and the verified result is
                         returned as a list: memory grows with the batch
    recover_stream(...)  one chunk at a time; each verified chunk goes to the caller's
                         `stage` callback: memory is bounded by the chunk size

A calculation that is not a per-row one (a join, an aggregation, a window, a filter)
cannot be verified chunk by chunk, so it is refused: by its declared `computation`, by
the output not holding exactly one row per input key, and by a re-run of a chunk in
another order or in part giving a row a different value.

Every refusal is a Blocked with a fixed message. A callback that raises anything, Blocked
included, is reported by the callback's name only: its own text never reaches the caller.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from contextlib import contextmanager


class Blocked(Exception):
    """The whole batch is withheld."""


class _Refusal(Blocked):
    """A refusal made here, whose message is ours and safe to show."""


def _refuse(message):
    return _Refusal(message)


@contextmanager
def _callback(name):
    """Report anything a user callback raises by its name alone, whatever it raised."""
    try:
        yield
    except _Refusal:
        raise
    except BaseException as exc:
        if not isinstance(exc, Exception):
            raise
        what = "refused the batch" if isinstance(exc, Blocked) else "failed"
        raise _refuse(f"the {name} callback {what}; its message is withheld") from None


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
    raise _refuse("unsupported record value")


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




_END = object()
_PER_ROW = "per_row"


def _pull(iterator, name):
    """The next item of a caller's iterator, or _END; its own errors are reported by name."""
    with _callback(name):
        try:
            return next(iterator)
        except StopIteration:
            return _END


def _iterator(iterable, name):
    with _callback(name):
        return iter(iterable)


def _identity(row, key):
    if type(row) not in (list, tuple, dict):
        raise _refuse("invalid record")
    try:
        identity = row[key]
    except (KeyError, IndexError, TypeError):
        raise _refuse("invalid row key") from None
    if type(identity) is not int and not (type(identity) is str and identity.strip()):
        raise _refuse("invalid row key")
    return identity


def _equal(a, b):
    """Same structure, same types and equal leaves, for two independent calculations
    (their leaves are not the same objects, so _unchanged cannot be used)."""
    if type(a) is not type(b):
        return False
    if type(a) is dict:
        return list(a) == list(b) and all(_equal(a[k], b[k]) for k in a)
    if type(a) in (list, tuple):
        return len(a) == len(b) and all(_equal(x, y) for x, y in zip(a, b))
    if type(a) is float:
        return a.hex() == b.hex()
    return a == b


def _index(rows, key, limit, name="source"):
    indexed = {}
    iterator = _iterator(rows, name)
    while True:
        # Read at most one excess record, even from an unbounded iterator.
        if len(indexed) == limit:
            if _pull(iterator, name) is not _END:
                raise _refuse("too many rows")
            return indexed
        row = _pull(iterator, name)
        if row is _END:
            return indexed
        identity = _identity(row, key)
        if identity in indexed:
            raise _refuse("duplicate row key")
        indexed[identity] = _copy(row)


def _authorize(authorize):
    with _callback("authorize"):
        answer = authorize()
    if answer is not True:
        raise _refuse("recovery not authorized")


def _check_plan(chunk_size, max_chunks, key, computation, callbacks):
    if any(type(n) is not int or n <= 0 for n in (chunk_size, max_chunks)):
        raise _refuse("invalid chunk limits")
    if type(key) is not int and not (type(key) is str and key.strip()):
        raise _refuse("invalid key selector")
    if computation != _PER_ROW:
        raise _refuse(
            f"computation {computation!r} cannot be verified chunk by chunk: only an "
            f"independent per-row calculation is supported; joins, aggregations, windows "
            f"and filters are refused")
    if not all(callable(fn) for fn in callbacks):
        raise _refuse("missing recovery callback")


def _calculate(chunk, ids, process, verify, key, probe):
    """Run one chunk and return its verified records in source order."""
    with _callback("process"):
        produced = process(_copy(chunk))
    output = _index(produced, key, len(ids), "process")
    if output.keys() != set(ids):
        raise _refuse("output keys differ from source: the calculation is not one result "
                      "per input row (a filter, join or aggregation?)")
    ordered = [output[k] for k in ids]
    if probe and len(chunk) > 1:
        _independent(chunk, ids, ordered, process, key)
    # Neither callback may retain a reference to a staged record.
    inputs, results = _copy(chunk), _copy(ordered)
    with _callback("verify"):
        accepted = verify(inputs, results)
    if accepted is not True or not _unchanged(chunk, inputs) or not _unchanged(ordered, results):
        raise _refuse("unverified values")
    return ordered


def _independent(chunk, ids, ordered, process, key):
    """A row's result must not depend on the other rows of its chunk. The chunk is
    calculated again in reverse and its first half alone; any row that comes out
    differently was combined with its neighbours (a join, a window, an aggregate).
    A smoke test, not a proof: the caller's `verify` stays the authority."""
    expected = dict(zip(ids, ordered))
    for part in (chunk[::-1], chunk[:len(chunk) // 2]):
        with _callback("process"):
            produced = process(_copy(part))
        again = _index(produced, key, len(part), "process")
        if again.keys() != {_identity(r, key) for r in part} or any(
                not _equal(expected[k], v) for k, v in again.items()):
            raise _refuse("results depend on the other rows of the chunk: only an independent "
                          "per-row calculation can be verified (a join, window or aggregation?)")


def recover(rows: Iterable[Record], *, chunk_size: int, max_chunks: int,
            process: Callable[[list[Record]], Iterable[Record]],
            verify: Callable[[list[Record], list[Record]], bool],
            authorize: Callable[[], bool], key: int | str = 0,
            computation: str = _PER_ROW) -> list[Record]:
    """Return verified records in source order or raise Blocked. Never publish.

    The source and the result are both held in memory, up to chunk_size * max_chunks
    rows; use recover_stream for a batch that should not be.
    """
    _check_plan(chunk_size, max_chunks, key, computation, (process, verify, authorize))
    try:
        _authorize(authorize)
        source = _index(rows, key, chunk_size * max_chunks)
        if not source:
            raise _refuse("empty source")
        keys = list(source)
        staged = []
        for start in range(0, len(keys), chunk_size):
            _authorize(authorize)
            ids = keys[start:start + chunk_size]
            staged.extend(_calculate([source[k] for k in ids], ids, process, verify, key,
                                     probe=False))
        _authorize(authorize)
        return staged
    except _Refusal:
        raise
    except Exception:
        raise _refuse("could not read or verify batch") from None


def recover_stream(rows: Iterable[Record], *, chunk_size: int, max_chunks: int,
                   process: Callable[[list[Record]], Iterable[Record]],
                   verify: Callable[[list[Record], list[Record]], bool],
                   authorize: Callable[[], bool],
                   stage: Callable[[int, list[Record]], None],
                   computation: str, key: int | str = 0,
                   discard: Callable[[], None] | None = None,
                   probe: bool = True) -> int:
    """Verify a batch one chunk at a time and hand each verified chunk to `stage`.

    Memory holds one chunk of source and result, never the batch. Return the number of
    rows staged, or raise Blocked, after calling `discard` (best effort) so the caller can
    drop what `stage` kept. Nothing is published here: `stage` must write to an isolated
    area (a staging table or file) that is read only after this returns.

    Args:
        rows: the source, in strictly ascending key order (for example `ORDER BY id`),
            keys all integers or all nonblank strings. That order is what lets a
            duplicate be found without remembering every key.
        stage: stage(index, records) once per chunk, in order, records in source order.
        computation: must be "per_row". Anything else (a join, an aggregation, a window,
            a filter) is refused before a row is read.
        discard: called once on a refusal, after the chunk that failed.
        probe: recalculate the first chunk in reverse and in part to catch a row whose
            result depends on its neighbours (a window, an aggregate carried on each
            row); costs two more process() calls per batch, not per chunk.
    """
    _check_plan(chunk_size, max_chunks, key, computation, (process, verify, authorize, stage))
    if discard is not None and not callable(discard):
        raise _refuse("missing recovery callback")
    try:
        try:
            return _stream(rows, chunk_size, max_chunks, process, verify, authorize, stage,
                           key, probe)
        except BaseException:
            if discard is not None:
                try:
                    discard()
                except Exception:      # noqa: BLE001 - the refusal below is what matters
                    pass
            raise
    except _Refusal:
        raise
    except Exception:
        raise _refuse("could not read or verify batch") from None


def _stream(rows, chunk_size, max_chunks, process, verify, authorize, stage, key, probe):
    _authorize(authorize)
    iterator = _iterator(rows, "source")
    last = _END
    staged = 0
    for index in range(max_chunks + 1):
        _authorize(authorize)
        if index == max_chunks:
            # The limit is reached: one more row is all it takes to refuse.
            if _pull(iterator, "source") is not _END:
                raise _refuse("too many rows")
            break
        chunk = []
        while len(chunk) < chunk_size:
            row = _pull(iterator, "source")
            if row is _END:
                break
            identity = _identity(row, key)
            if last is not _END and (type(identity) is not type(last) or identity <= last):
                raise _refuse("source keys must be of one type and strictly ascending")
            last = identity
            chunk.append(_copy(row))
        if not chunk:
            break
        ids = [_identity(row, key) for row in chunk]
        done = _calculate(chunk, ids, process, verify, key, probe and index == 0)
        with _callback("stage"):
            stage(index, _copy(done))
        staged += len(done)
    if not staged:
        raise _refuse("empty source")
    _authorize(authorize)
    return staged
