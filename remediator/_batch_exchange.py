"""Data-only messages for a trusted, application-provided request/reply channel."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from . import source
from .multi_sink import digest, encode


class BatchBlocked(ValueError):
    """This delivery could not be verified. Do not run the existing writer."""


def require_access(*checks):
    try:
        if all(check() is True for check in checks):
            return
    except Exception:  # noqa: BLE001 - hide application callback details
        raise BatchBlocked("access check failed") from None
    raise BatchBlocked("access denied or ownership lost")


@dataclass(frozen=True)
class Close:
    proof: source.Evidence
    retained: bool
    order: tuple[str, ...]
    checksum: str


def read_close(scope, record):
    if record is None:
        raise BatchBlocked("missing close")
    try:
        if type(record) not in (list, tuple):
            raise ValueError
        entries, seal, retained, checksum = record
        if (
            type(entries) is not str
            or type(retained) is not int
            or retained not in (0, 1)
            or digest(record[:3]) != checksum
        ):
            raise ValueError
        parsed = json.loads(entries)
        if type(parsed) is not list or any(
            type(p) is not list
            or len(p) != 2
            or any(type(h) is not str or len(h) != 64 for h in p)
            for p in parsed
        ):
            raise ValueError
        ordered = tuple(map(tuple, parsed))
        proof = source.Evidence(scope, tuple(sorted(ordered)), True, True, seal)
        if source.compare(scope, (), proof).missing is None:
            raise ValueError
        return Close(proof, bool(retained), tuple(k for k, _ in ordered), checksum)
    except (TypeError, ValueError, RecursionError):
        raise BatchBlocked("invalid close") from None


def check_receipt(root: Path, scope, checksum: str, *, reserve=False):
    """The recovery journal binds content. Also pin row order across restarts."""
    path = root / "receipts.db"
    try:
        if reserve:
            root.mkdir(parents=True, exist_ok=True)
        elif not path.exists():
            return
        mode = "rwc" if reserve else "ro"
        with (
            closing(sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True)) as db,
            db,
        ):
            if reserve:
                db.execute("BEGIN IMMEDIATE")
                db.execute("""CREATE TABLE IF NOT EXISTS receipts(
                    job, day, checksum, PRIMARY KEY(job, day))""")
                db.execute(
                    "INSERT OR IGNORE INTO receipts VALUES(?,?,?)",
                    (scope.job, scope.day, checksum),
                )
            receipt = db.execute(
                "SELECT checksum FROM receipts WHERE job=? AND day=?",
                (scope.job, scope.day),
            ).fetchone()
            if receipt is not None and receipt != (checksum,):
                raise BatchBlocked("conflicting close")
    except (OSError, sqlite3.Error):
        raise BatchBlocked("receipt unavailable") from None


def _unique(items):
    data = dict(items)
    if len(data) != len(items):
        raise ValueError
    return data


@dataclass(frozen=True)
class Channel:
    job: str
    day: str
    key: int | str

    def pack(self, op, **fields):
        return encode(
            dict(v=1, job=self.job, day=self.day, key=self.key, op=op, **fields)
        ).encode()

    def unpack(self, body, *, reply=False):
        try:
            if type(body) is not bytes:
                raise ValueError
            msg = json.loads(body.decode("utf8"), object_pairs_hook=_unique)
            if (
                type(msg) is not dict
                or type(msg.get("v")) is not int
                or msg.get("v") != 1
                or msg.get("job") != self.job
                or msg.get("day") != self.day
                or type(msg.get("key")) is not type(self.key)
                or msg.get("key") != self.key
            ):
                raise ValueError
            op = msg.get("op")
            if op == "close":
                fields = {"record"} if reply else set()
                if not reply and "have" in msg:
                    if type(msg["have"]) is not str or len(msg["have"]) != 64:
                        raise ValueError
                    fields.add("have")
            elif op == "rows":
                fields = {"checksum", "rows" if reply else "keys"}
            else:
                raise ValueError
            if msg.keys() != {"v", "job", "day", "key", "op"} | fields:
                raise ValueError
        except (TypeError, ValueError, RecursionError):
            raise BatchBlocked("invalid exchange message") from None
        return msg

    def call(self, exchange, op, **fields):
        try:
            body = exchange(self.pack(op, **fields))
        except Exception:  # noqa: BLE001 - transport details can include private data
            raise BatchBlocked("exchange unavailable") from None
        reply = self.unpack(body, reply=True)
        if reply["op"] != op or reply.get("checksum") != fields.get("checksum"):
            raise BatchBlocked("wrong exchange reply")
        return reply

    def fetch_close(self, exchange, pairs):
        # A matching ordered manifest can be reconstructed locally. Its seal
        # and checksum still come from the producer and are verified as usual.
        entries = encode(
            [(source.fingerprint(k), source.fingerprint(v)) for k, v in pairs]
        )
        record = self.call(exchange, "close", have=digest(entries))["record"]
        if type(record) is list and len(record) == 4 and record[0] is None:
            record[0] = entries
        return record


def verify_requested(close, checksum, keys):
    if (
        not close.retained
        or checksum != close.checksum
        or type(keys) is not list
        or not keys
        or len(keys) > len(close.order)
        or any(type(k) is not str for k in keys)
        or len(set(keys)) != len(keys)
        or not set(keys).issubset(close.order)
    ):
        raise BatchBlocked("invalid row request")


def verified_rows(close, keys, items):
    """Only release and accept exactly the requested rows from this close."""
    expected = dict(close.proof.entries)
    remaining = set(keys)
    if type(items) is not list or len(items) != len(remaining):
        raise BatchBlocked("incomplete supply")
    try:
        for item in items:
            if type(item) not in (tuple, list) or len(item) != 2:
                raise ValueError
            identity, raw = item
            if type(identity) is not str or type(raw) is not str:
                raise ValueError
            key = source.fingerprint(identity)
            payload = encode(json.loads(raw, object_pairs_hook=_unique))
            if key not in remaining or source.fingerprint(payload) != expected[key]:
                raise ValueError
            remaining.remove(key)
    except (TypeError, ValueError, RecursionError):
        raise BatchBlocked("invalid supply") from None
    return items
