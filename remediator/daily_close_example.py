"""Two ticks, one late correction and one loss before intake. Local fixtures only."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from . import catchup, multi_sink, source
from .daily_close import recover_day
from .multi_sink_local import CsvSink, SQLiteSink
from .recollection import Shipment, View


def example(root):
    store = root / "daily"
    first = source.Scope("orders", "2026-01-01", "v1", "r1", 1)
    second = replace(first, day="2026-01-02", input_version="v2")
    correction = replace(first, input_version="v3", generation=2)
    catchup.initialize(store, first.job, first.revision, first.day)
    approved = catchup.plan(store).store_id
    db = SQLiteSink(root / "consumer")
    archive = {
        first: (("a", 10),),
        second: (("b", 20), ("c", 5)),
        correction: (("a", 12),),
    }
    received = {first: (("a", 10),), second: (("b", 20),), correction: (("a", 12),)}

    def load(scope):
        def close(rows):
            return source.capture(scope, rows, closed=True, complete=True)

        rows = received[scope]
        return View(
            close(rows), close(rows), Shipment(scope, rows), close(archive[scope])
        )

    def supply(scope, keys):
        return Shipment(
            scope, tuple(p for p in archive[scope] if source.fingerprint(p[0]) in keys)
        )

    def tick(day, manifest):
        # These approvals are confined to the temporary directory.
        return recover_day(
            root / "ledger",
            {"db": db, "csv": CsvSink(root / "files")},
            store=store,
            approved_store=approved,
            as_of=day,
            latest=lambda: manifest,
            load=load,
            supply=supply,
            arrived={s.day: day for s in manifest},
            mode="witness",
            apply=True,
            policy=lambda s: s in manifest,
            fenced=lambda: True,
            approve_sql=lambda p: p.store_id == approved,
            authorize=lambda name, wanted: name in {"db", "csv"},
        )

    assert tick(first.day, (first,)).complete
    result = tick(second.day, (second, correction))
    assert result.complete and result.witness_checks[0].missing == 1
    key = multi_sink.digest([multi_sink.encode(["orders", "rolling7"]), second.day])
    assert db.read(key).rows == (("total", "37"),)
    replay = tick(second.day, (second, correction))
    assert replay.complete and not replay.used.get("writes")
    print("Recovered one order, verified total 37, zero replay writes.")


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        example(Path(folder).resolve())
