"""Run with python -m examples.catchup from the checkout."""
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator import catchup as c


def main():
    with TemporaryDirectory() as folder:
        path = Path(folder).resolve() / "sales.db"
        c.initialize(path, "sales", "sum-v1", "2025-01-31")
        approved = c.plan(path).store_id  # Demo operator authorizes this new database only.
        c.advance(path, "2025-02-01")
        for source in (
            c.Source("2025-02-01", "2025-02-01", 1, "b1", ()),
            c.Source("2025-01-31", "2025-02-01", 1, "a1", (("order", 8),)),
            c.Source("2025-01-31", "2025-02-01", 2, "a2", (("order", 9),)),
        ):
            # Synthetic manifest. In production obtain the digest independently.
            digest = source.digest("sales", "sum-v1")
            c.register(path, source, verified_digest=digest)
            reviewed = c.plan(path)
            print("changes", [(x.expected.kind, x.expected.partition) for x in reviewed.changes])
            result = c.repair(path, reviewed, approved_store=approved)
            print("verified through", result.verified_through, "blocked", result.blocked)
        assert result.verified_through == "2025-02-01"
        assert not c.publish(result.expected, verify=lambda out: c.read(path, out))


if __name__ == "__main__":
    main()
