"""Read-only local adapters. Each SQLite file is an independent closed snapshot."""

import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

from . import source
from .recollection import Shipment, View


@contextmanager
def _read(path):
    with closing(
        sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        db.execute("BEGIN")
        ((job, day, version, revision, generation, closed, complete),) = db.execute(
            "SELECT * FROM cut"
        )
        yield (
            db,
            source.Scope(job, day, version, revision, generation),
            closed == 1,
            complete == 1,
        )


@dataclass(frozen=True)
class Local:
    head: Path
    intake: Path
    producer: Path
    delivery: Path
    archive: Path

    def latest(self):
        return source.Scope(**json.loads(self.head.read_text(encoding="utf8")))

    def load(self, scope):
        with _read(self.intake) as (db, cut, closed, complete):
            receipt = source.capture(
                cut,
                db.execute("SELECT id,amount FROM items"),
                closed=closed,
                complete=complete,
            )
        view = self.load_producer(scope)
        return View(receipt, view.producer, view.delivery)

    def load_producer(self, scope):
        with _read(self.producer) as (db, cut, closed, complete):
            producer = source.capture(
                cut,
                db.execute("SELECT id,amount FROM items"),
                closed=closed,
                complete=complete,
            )
        data = json.loads(self.delivery.read_text(encoding="utf8"))
        return View(
            None,
            producer,
            Shipment(source.Scope(**data["scope"]), data["rows"], data["observed"]),
        )

    def supply(self, scope, keys):
        with _read(self.archive) as (db, cut, closed, complete):
            if scope != cut or not closed or not complete:
                return None
            if keys is None:
                rows = tuple(db.execute("SELECT id,amount FROM items"))
            else:
                rows = tuple(
                    row
                    for key in keys
                    for row in db.execute(
                        "SELECT id,amount FROM items WHERE fingerprint=?", (key,)
                    )
                )
            return Shipment(cut, rows)
