"""Verify an immutable delivery before handing rows to an existing batch writer."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable
from contextlib import closing, contextmanager
from pathlib import Path

from . import source
from ._batch_exchange import (
    BatchBlocked,
    Channel,
    check_receipt,
    read_close,
    require_access,
    verified_rows,
    verify_requested,
)
from .multi_sink import digest, encode
from .multi_sink_local import SQLiteSink
from .recollection import Shipment, View, recover

Row = list | tuple | dict


def _validate(value):
    # JSON silently stringifies object keys and turns nested tuples into lists.
    if type(value) is dict:
        for k, v in value.items():
            if type(k) is not str:
                raise ValueError("expected string field names")
            k.encode()
            _validate(v)
    elif type(value) is list:
        for v in value:
            _validate(v)
    elif type(value) is str:
        value.encode()
    elif value is not None and type(value) not in (int, float, bool):
        raise ValueError("expected JSON values")


def _decode(payload):
    as_tuple, row = json.loads(payload)
    return tuple(row) if as_tuple else row


class Batch:
    """One immutable producer close per job and ISO day in a dedicated directory.

    Use a field name for dicts or a nonnegative column index for lists/tuples.
    Set exchange to a trusted bytes-to-bytes call to the producer's respond
    method to keep all consumer state separate from the producer's archive.
    Only transport loss is recoverable. Use recollection.recover for revisions,
    independent intake evidence or multiple destinations.
    """

    def __init__(
        self,
        root: str | Path,
        job: str,
        day: str,
        *,
        key: str | int = 0,
        exchange: Callable[[bytes], bytes] | None = None,
    ):
        if not ((type(key) is int and key >= 0) or (type(key) is str and key.strip())):
            raise ValueError("expected a field name or nonnegative column")
        if type(key) is str:
            key.encode()
        if exchange is not None and not callable(exchange):
            raise ValueError("expected an exchange callable")
        self.root = Path(root).resolve()
        self.key = key
        self.scope = source.Scope(job, day, day, "batch-v1:" + encode(key), 1)
        self._partition = (job, day)
        self._path = self.root / "source.db"
        self._exchange = exchange
        self._channel = Channel(job, day, key)

    def _pairs(self, rows, originals):
        # Compare dicts by content, but return the exact field order delivered.
        if isinstance(rows, (str, bytes, dict)) or rows is None:
            raise ValueError("expected an iterable of rows")
        for row in rows:
            if type(self.key) is str:
                if type(row) is not dict or self.key not in row:
                    raise ValueError("missing key field")
            elif type(row) not in (list, tuple) or self.key >= len(row):
                raise ValueError("missing key column")
            key = row[self.key]
            if type(key) is not int and not (
                type(key) is str and key.strip() and "\0" not in key
            ):
                raise ValueError("expected a nonempty string or integer key")
            is_tuple = type(row) is tuple
            data = list(row) if is_tuple else row
            _validate(data)
            raw = json.dumps([is_tuple, data], separators=(",", ":"), allow_nan=False)
            pair = (encode(key), encode([is_tuple, data]))
            originals[pair] = raw
            yield pair

    def seal(self, rows: Iterable[Row], *, retain: bool = False) -> None:
        """Commit a complete, closed upstream read before transport. Retention is opt-in."""
        if self._exchange is not None:
            raise BatchBlocked("only a producer can seal")
        if type(retain) is not bool:
            raise ValueError("expected a boolean retention choice")
        originals = {}
        pairs = tuple(self._pairs(rows, originals))
        proof = source.capture(self.scope, pairs, closed=True, complete=True)
        hashes = dict(proof.entries)
        if len(hashes) != len(pairs):
            raise ValueError("duplicate producer key")
        # Evidence is sorted by key hash. Also bind the producer's order for
        # partial deliveries without reading the entire archive on recovery.
        order = [source.fingerprint(k) for k, _ in pairs]
        entries = encode([(key, hashes[key]) for key in order])
        record = (entries, proof.seal, int(retain))
        record += (digest(record),)
        self.root.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS closes(
                job, day, entries, seal, retained, checksum, PRIMARY KEY(job, day))""")
            db.execute("""CREATE TABLE IF NOT EXISTS saved(
                job, day, hash, id, payload, PRIMARY KEY(job, day, hash))""")
            old = db.execute(
                "SELECT entries,seal,retained,checksum FROM closes WHERE job=? AND day=?",
                self._partition,
            ).fetchone()
            if old is not None:
                if old != record:
                    raise BatchBlocked("conflicting close")
                return
            db.execute(
                "INSERT INTO closes VALUES(?,?,?,?,?,?)", self._partition + record
            )
            if retain:
                db.executemany(
                    "INSERT INTO saved VALUES(?,?,?,?,?)",
                    (
                        self._partition + (h, p[0], originals[p])
                        for h, p in zip(order, pairs)
                    ),
                )

    @contextmanager
    def _reader(self):
        if self._exchange is not None:
            yield None
            return
        try:
            with closing(
                sqlite3.connect(self._path.as_uri() + "?mode=ro", uri=True)
            ) as db:
                yield db
        except sqlite3.Error:
            raise BatchBlocked("source unavailable") from None

    def _record(self, db, pairs=()):
        if self._exchange is not None:
            return self._channel.fetch_close(self._exchange, pairs)
        return db.execute(
            "SELECT entries,seal,retained,checksum FROM closes WHERE job=? AND day=?",
            self._partition,
        ).fetchone()

    def _saved(self, db, close, keys):
        if self._exchange is not None:
            reply = self._channel.call(
                self._exchange, "rows", checksum=close.checksum, keys=keys
            )
            return verified_rows(close, keys, reply["rows"])
        return [
            pair
            for key in keys
            for pair in db.execute(
                "SELECT id,payload FROM saved WHERE job=? AND day=? AND hash=?",
                self._partition + (key,),
            )
        ]

    def respond(self, request: bytes, *, allowed: Callable[[], bool]) -> bytes:
        """Answer one authenticated request for this specific job and day.

        The application's endpoint selects the producer and provides live read
        authorization. Never select a storage path from an incoming message.
        """
        if self._exchange is not None:
            raise BatchBlocked("only a producer can respond")
        require_access(allowed)
        message = self._channel.unpack(request)
        with self._reader() as db:
            db.execute("BEGIN")
            record = self._record(db)
            close = read_close(self.scope, record)
            if message["op"] == "close":
                if message.get("have") == digest(record[0]):
                    record = (None, *record[1:])
                reply = self._channel.pack("close", record=record)
            else:
                keys = message["keys"]
                verify_requested(close, message["checksum"], keys)
                require_access(allowed)
                items = self._saved(db, close, keys)
                reply = self._channel.pack(
                    "rows",
                    checksum=close.checksum,
                    rows=verified_rows(close, keys, items),
                )
        require_access(allowed)
        return reply

    def check(self, rows: Iterable[Row]) -> list[Row]:
        """Return a verified copy in delivery order. Never stage or resupply."""
        originals = {}
        pairs = tuple(self._pairs(rows, originals))
        with self._reader() as db:
            close = read_close(self.scope, self._record(db, pairs))
        check = source.compare(self.scope, pairs, close.proof)
        if not check.ok:
            raise BatchBlocked(check.reason)
        if self._exchange is not None:
            check_receipt(self.root, self.scope, close.checksum)
        return [_decode(originals[pair]) for pair in pairs]

    def repair(
        self,
        rows: Iterable[Row],
        *,
        allowed: Callable[[], bool],
        fenced: Callable[[], bool],
    ) -> list[Row]:
        """Stage only verified rows and return them to the caller's own writer.

        Both live callbacks must return True. The caller holds exclusive write
        ownership through the business commit. Repaired deliveries follow
        producer order. Complete deliveries keep their own order.
        """

        require_access(fenced, allowed)
        originals = {}
        pairs = tuple(self._pairs(rows, originals))
        stage = SQLiteSink(self.root / "staging.db")
        with self._reader() as db:
            close = read_close(self.scope, self._record(db, pairs))
            if not close.retained:
                raise BatchBlocked("retention not enabled")
            if self._exchange is not None:
                require_access(fenced, allowed)
                check_receipt(self.root, self.scope, close.checksum, reserve=True)

            def latest():
                if self._exchange is not None:
                    # The immutable close is pinned locally for this job/day.
                    return self.scope
                head = db.execute(
                    "SELECT checksum FROM closes WHERE job=? AND day=?",
                    self._partition,
                ).fetchone()
                if head != (close.checksum,):
                    raise BatchBlocked("close changed")
                return self.scope

            def supply(scope, keys):
                require_access(fenced, allowed)
                items = self._saved(db, close, keys)
                require_access(fenced, allowed)
                selected = []
                for item, raw in items:
                    pair = item, encode(json.loads(raw))
                    originals[pair] = raw
                    selected.append(pair)
                return Shipment(scope, tuple(selected))

            report = recover(
                self.root / "ledger.db",
                {"staging": stage},
                mode="producer",
                latest=latest,
                load=lambda s: View(None, close.proof, Shipment(s, pairs)),
                supply=supply,
                apply=True,
                policy=lambda s: s == self.scope and allowed(),
                fenced=fenced,
                authorize=lambda name, snapshot: name == "staging" and allowed(),
            )
        if not report.partition_complete:
            raise BatchBlocked(report.reason)
        require_access(fenced, allowed)
        stream = digest(self._partition)
        try:
            snapshot = stage.read(stream)
        except sqlite3.Error:
            raise BatchBlocked("staging unavailable") from None
        if self._exchange is None:
            with self._reader() as db:
                if read_close(self.scope, self._record(db)) != close:
                    raise BatchBlocked("close changed")
        if (
            snapshot is None
            or snapshot.stream != stream
            or snapshot.generation != self.scope.generation
        ):
            raise BatchBlocked("staging generation")
        if not source.compare(self.scope, snapshot.rows, close.proof).ok:
            raise BatchBlocked("staging mismatch")
        if len(pairs) != len(snapshot.rows):
            staged = {source.fingerprint(p[0]): p for p in snapshot.rows}
            pairs = tuple(staged[key] for key in close.order)
        result = [_decode(originals[pair]) for pair in pairs]
        require_access(fenced, allowed)
        return result
