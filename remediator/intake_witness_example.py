"""Recover an order omitted from intake, storage and delivery together."""

import json
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory

from . import source
from .multi_sink import digest
from .multi_sink_local import SQLiteSink
from .recollection import recover
from .recollection_example import snapshot
from .recollection_local import Local


def example(root):
    scope = source.Scope("orders", "2026-01-02", "closed-1", "v1", 1)
    provider = Local(
        root / "head.json",
        root / "receipt.db",
        root / "producer.db",
        root / "delivery.json",
        root / "archive.db",
    )
    # The sender closes its order book before the receiver drops an order.
    sent = (("first", 10), ("second", 20))
    witness = source.capture(scope, sent, closed=True, complete=True)
    snapshot(provider.archive, scope, sent)
    received = sent[:1]
    snapshot(provider.intake, scope, received)
    snapshot(provider.producer, scope, received)
    provider.head.write_text(json.dumps(asdict(scope)), encoding="utf8")
    provider.delivery.write_text(
        json.dumps({"scope": asdict(scope), "rows": received, "observed": True}),
        encoding="utf8",
    )

    def load(cut):
        return replace(provider.load(cut), witness=witness)

    # The example owns all writers and files in its disposable directory.
    sink = SQLiteSink(root / "output.db")
    result = recover(
        root / "ledger.db",
        {"orders": sink},
        mode="witness",
        latest=provider.latest,
        load=load,
        supply=provider.supply,
        apply=True,
        fenced=lambda: True,
        policy=lambda cut: cut == scope,
        authorize=lambda name, snapshot: name == "orders",
    )
    if not result.complete:
        raise RuntimeError(result.reason)
    published = sink.read(digest([scope.job, scope.day]))
    print("missing before receipt", result.witness_checks[0].missing)
    print("published", published.rows)
    return result, published


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        example(Path(folder).resolve())
