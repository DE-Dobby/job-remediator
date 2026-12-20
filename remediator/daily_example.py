"""Synthetic private stores only. Run python -m remediator.daily_example."""

from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from . import catchup as c
from . import daily
from . import multi_sink as ms
from .multi_sink_local import CsvSink, SQLiteSink
from .recovery_testing import Adapter, Scope, Snapshot

SCOPE = Scope("sales", "2026-01-01", "v1", "sum1")
ROWS = (("a", 3), ("b", 5))


def stores(root):
    return {
        "sql": SQLiteSink(root / "consumer.db"),
        "csv": CsvSink(root / "csv"),
        "index": SQLiteSink(root / "search.db", search=True),
    }


def initialize(root, scope):
    path = root / "sales.db"
    c.initialize(path, scope.job, scope.revision, scope.partition)
    (root / "permit").write_text(c.plan(path).store_id)


def deliver(root, scope, rows, observer, *, reference=ROWS, budget=12, record=False):
    if rows != reference:
        return None
    source = c.Source(
        scope.partition, scope.partition, 1, scope.input_version, reference
    )
    permit = (root / "permit").read_text()
    sinks = stores(root)

    def instrument(name, sink):
        def publish(expected, previous, guard):
            sink.publish(expected, previous, guard)
            with NamedTemporaryFile(
                dir=root, prefix=f"published-{name}-", delete=False
            ):
                pass

        return daily.Destination(sink.identity, sink.read, publish)

    if record:
        sinks = {name: instrument(name, sink) for name, sink in sinks.items()}
    return daily.run(
        root / "sales.db",
        root / "ledger.db",
        sinks,
        inputs=[(source, source.digest(scope.job, scope.revision))],
        approved_store=permit,
        approve_sql=lambda plan: plan.store_id == permit,
        authorize=lambda name, wanted: name in sinks,
        fenced=lambda: root.joinpath("permit").read_text() == permit,
        budget=budget,
        observer=observer,
    )


def read(root, scope):
    rows = []
    visible = []
    for name, sink in stores(root).items():
        for kind in ("detail", "daily", "rolling7", "monthly"):
            stream = ms.digest([ms.encode([scope.job, kind]), scope.partition])
            head = sink.read(stream)
            if head is not None:
                visible.append((name, kind))
                rows.extend((f"{name}/{kind}/{k}", v) for k, v in head.rows)
    writes = len(list(root.glob("published-*")))
    if writes != len(visible) or (writes == 1 and visible != [("sql", "detail")]):
        raise ValueError("unexpected intermediate publication")
    if (
        writes == 12
        and not daily.run(root / "sales.db", root / "ledger.db", stores(root)).complete
    ):
        raise ValueError("unverified final receipt")
    return Snapshot(tuple(rows), writes)


def example(empty=False):
    fixture = () if empty else ROWS
    totals = (("total", "0" if empty else "8"),)
    expected = tuple(
        (f"{name}/{kind}/{k}", str(value))
        for name in ("sql", "csv", "index")
        for kind in ("detail", "daily", "rolling7", "monthly")
        for k, value in (fixture if kind == "detail" else totals)
    )
    return Adapter(
        SCOPE,
        fixture,
        initialize,
        partial(deliver, reference=fixture, record=True),
        read,
        Snapshot(expected, 12),
        after_commit=Snapshot(expected[: len(fixture)], 1),
    )


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        initialize(root, SCOPE)
        for budget in (1, 11, 0):
            result = deliver(root, SCOPE, ROWS, None, budget=budget)
            print(
                budget,
                result.publications["detail", SCOPE.partition].states,
                result.published_through,
            )
            assert result.complete == (budget != 1)


if __name__ == "__main__":
    main()
