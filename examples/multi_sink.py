"""Run from the repository root with python -m examples.multi_sink."""

from pathlib import Path
from tempfile import TemporaryDirectory

from remediator.multi_sink import Batch, Target, digest, reconcile
from remediator.multi_sink_local import CsvSink, SQLiteSink


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        rows = {"example": "daily total"}
        batch = Batch("daily", "2025-02-02", "source-v1", "rules-v1", 1, digest(rows))
        targets = {
            "sql": Target(SQLiteSink(root / "daily.db"), rows),
            "csv": Target(CsvSink(root / "exports"), rows),
            "index": Target(SQLiteSink(root / "index.db", search=True), rows),
        }
        args = (root / "ledger.db", batch, targets)

        # Exclusive temporary stores, no other producer.
        def resume(limit):
            return reconcile(
                *args,
                apply=True,
                budget=limit,
                fenced=lambda: True,
                authorize=lambda name, snapshot: name in targets,
            )

        first = resume(1)
        print(first.states)
        assert not first.complete
        print(resume(2).states)
        assert reconcile(*args).complete


if __name__ == "__main__":
    main()
