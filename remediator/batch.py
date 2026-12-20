"""Verify an immutable delivery before handing rows to an existing batch writer."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable
from contextlib import closing, contextmanager
from pathlib import Path

from . import source
from .multi_sink import digest, encode
from .multi_sink_local import SQLiteSink
from .recollection import Shipment, View, recover

Row = list | tuple | dict


class BatchBlocked(ValueError):
    """This delivery could not be verified. Do not run the existing writer."""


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
    Only transport loss is recoverable. Use recollection.recover for revisions,
    independent intake evidence or multiple destinations.
    """

    def __init__(self, root: str | Path, job: str, day: str, *, key: str | int = 0):
        if not ((type(key) is int and key >= 0) or (type(key) is str and key.strip())):
            raise ValueError("expected a field name or nonnegative column")
        if type(key) is str:
            key.encode()
        self.root = Path(root).resolve()
        self.key = key
        self.scope = source.Scope(job, day, day, "batch-v1:" + encode(key), 1)
        self._partition = (job, day)
        self._path = self.root / "source.db"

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
        try:
            with closing(
                sqlite3.connect(self._path.as_uri() + "?mode=ro", uri=True)
            ) as db:
                yield db
        except sqlite3.Error:
            raise BatchBlocked("source unavailable") from None

    def _close(self, db):
        record = db.execute(
            "SELECT entries,seal,retained,checksum FROM closes WHERE job=? AND day=?",
            self._partition,
        ).fetchone()
        if record is None:
            raise BatchBlocked("missing close")
        entries, seal, retained, checksum = record
        try:
            if digest(record[:3]) != checksum:
                raise BatchBlocked("invalid close")
            ordered = tuple(map(tuple, json.loads(entries)))
            proof = source.Evidence(
                self.scope, tuple(sorted(ordered)), True, True, seal
            )
            if source.compare(self.scope, (), proof).missing is None:
                raise BatchBlocked("invalid close")
        except (TypeError, ValueError):
            raise BatchBlocked("invalid close") from None
        return proof, retained, tuple(k for k, _ in ordered), checksum

    def check(self, rows: Iterable[Row]) -> list[Row]:
        """Return a verified copy in delivery order. Never stage or resupply."""
        originals = {}
        pairs = tuple(self._pairs(rows, originals))
        with self._reader() as db:
            proof, *_ = self._close(db)
        check = source.compare(self.scope, pairs, proof)
        if not check.ok:
            raise BatchBlocked(check.reason)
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

        def require_access():
            try:
                if fenced() is True and allowed() is True:
                    return
            except Exception:  # noqa: BLE001 - hide application callback details
                raise BatchBlocked("access check failed") from None
            raise BatchBlocked("access denied or ownership lost")

        require_access()
        originals = {}
        pairs = tuple(self._pairs(rows, originals))
        stage = SQLiteSink(self.root / "staging.db")
        with self._reader() as db:
            close = self._close(db)
            proof, retained, order, checksum = close
            if retained != 1:
                raise BatchBlocked("retention not enabled")

            def latest():
                head = db.execute(
                    "SELECT checksum FROM closes WHERE job=? AND day=?",
                    self._partition,
                ).fetchone()
                if head != (checksum,):
                    raise BatchBlocked("close changed")
                return self.scope

            def supply(scope, keys):
                require_access()
                selected = []
                for key in keys:
                    for item, raw in db.execute(
                        "SELECT id,payload FROM saved WHERE job=? AND day=? AND hash=?",
                        self._partition + (key,),
                    ):
                        pair = item, encode(json.loads(raw))
                        originals[pair] = raw
                        selected.append(pair)
                return Shipment(scope, tuple(selected))

            report = recover(
                self.root / "ledger.db",
                {"staging": stage},
                mode="producer",
                latest=latest,
                load=lambda s: View(None, proof, Shipment(s, pairs)),
                supply=supply,
                apply=True,
                policy=lambda s: s == self.scope and allowed(),
                fenced=fenced,
                authorize=lambda name, snapshot: name == "staging" and allowed(),
            )
        if not report.partition_complete:
            raise BatchBlocked(report.reason)
        require_access()
        stream = digest(self._partition)
        try:
            snapshot = stage.read(stream)
        except sqlite3.Error:
            raise BatchBlocked("staging unavailable") from None
        with self._reader() as db:
            if self._close(db) != close:
                raise BatchBlocked("close changed")
        if (
            snapshot is None
            or snapshot.stream != stream
            or snapshot.generation != self.scope.generation
        ):
            raise BatchBlocked("staging generation")
        if not source.compare(self.scope, snapshot.rows, proof).ok:
            raise BatchBlocked("staging mismatch")
        if len(pairs) != len(snapshot.rows):
            staged = {source.fingerprint(p[0]): p for p in snapshot.rows}
            pairs = tuple(staged[key] for key in order)
        result = [_decode(originals[pair]) for pair in pairs]
        require_access()
        return result
