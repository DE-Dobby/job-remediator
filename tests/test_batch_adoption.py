"""Exercise the local batch adapter at the caller and SQLite boundaries."""

import json
import multiprocessing
import os
import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import patch

from remediator.batch import Batch, BatchBlocked
from remediator.multi_sink_local import SQLiteSink

DAY = "2026-01-02"
ROWS = [["a", 10], ["b", 20], ["c", 30]]


def permit():
    return True


def repair(batch, rows, *, allowed=permit, fenced=permit):
    return batch.repair(rows, allowed=allowed, fenced=fenced)


def exit_after_publish(root):
    publish = SQLiteSink.publish

    def interrupt(*args, **kwargs):
        publish(*args, **kwargs)
        os._exit(23)

    with patch.object(SQLiteSink, "publish", interrupt):
        repair(Batch(root, "orders", DAY), ROWS[:1])


class BatchAdoptionTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.batch = Batch(self.root, "orders", DAY)

    def versions(self):
        path = self.root / "staging.db"
        if not path.exists():
            return 0
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='ms_versions'"
            ).fetchone():
                return 0
            return db.execute("SELECT count(*) FROM ms_versions").fetchone()[0]

    def test_check_does_not_repair_or_stage(self):
        self.batch.seal(iter(ROWS), retain=True)
        self.assertEqual(self.batch.check(reversed(ROWS)), ROWS[::-1])
        with self.assertRaises(BatchBlocked):
            self.batch.check(ROWS[:-1])
        self.assertEqual(self.versions(), 0)
        self.assertCountEqual(repair(self.batch, iter(ROWS[:-1])), ROWS)
        self.assertEqual(repair(self.batch, reversed(ROWS)), ROWS[::-1])
        self.assertCountEqual(repair(self.batch, []), ROWS)
        self.assertEqual(self.versions(), 1)

    def test_typed_ids_and_structured_values(self):
        batch = Batch(self.root, "events", DAY, key="id")
        rows = [
            {"id": "1", "data": {"tags": ["a", "b"], "count": 0}},
            {"id": 1, "data": [None, True, "東京"]},
        ]
        batch.seal(rows, retain=True)
        reordered = {"data": {"count": 0, "tags": ["a", "b"]}, "id": "1"}
        self.assertEqual(batch.check([reordered, rows[1]]), rows)
        self.assertCountEqual(repair(batch, rows[1:]), rows)
        with self.assertRaises(BatchBlocked):
            repair(batch, [{"id": 1, "data": [None, 1, "東京"]}])

    def test_nonleading_key_preserves_tuple_rows(self):
        batch = Batch(self.root, "scores", DAY, key=1)
        scores = [(2, "first"), (2, "second")]
        batch.seal(scores, retain=True)
        self.assertCountEqual(repair(batch, scores[:1]), scores)

    def test_complete_delivery_keeps_field_order(self):
        batch = Batch(self.root, "events", DAY, key="id")
        original = {"amount": 10, "meta": {"a": 1, "z": 2}, "id": "one"}
        received = {"id": "one", "meta": {"z": 2, "a": 1}, "amount": 10}
        batch.seal([original], retain=True)
        for result in (batch.check([received]), repair(batch, [received])):
            self.assertEqual(result, [received])
            self.assertEqual(list(result[0]), ["id", "meta", "amount"])
            self.assertEqual(list(result[0]["meta"]), ["z", "a"])

    def test_partial_delivery_recovers_producer_row_order(self):
        original = [ROWS[2], ROWS[0], ROWS[1]]
        self.batch.seal(iter(original), retain=True)
        self.assertEqual(repair(self.batch, [ROWS[1], ROWS[2]]), original)
        self.assertEqual(repair(self.batch, []), original)
        self.assertEqual(repair(self.batch, ROWS), ROWS)

    def test_reordered_close_conflicts_without_changing_repair_order(self):
        self.batch.seal(ROWS, retain=True)
        with self.assertRaises(BatchBlocked):
            self.batch.seal(reversed(ROWS), retain=True)
        self.assertEqual(repair(self.batch, []), ROWS)

    def test_partial_repair_keeps_field_order_from_each_input(self):
        batch = Batch(self.root, "events", DAY, key="id")
        missing = {"id": "z", "amount": 9, "meta": {"b": 0, "a": 1}}
        delivered = {"amount": 1, "id": "a"}
        batch.seal([missing, {"id": "a", "amount": 1}], retain=True)
        # The archive no longer has the delivered row. Only "z" needs fetching.
        with closing(sqlite3.connect(self.root / "source.db")) as db, db:
            db.execute("DELETE FROM saved WHERE id=?", (json.dumps("a"),))
            self.assertEqual(db.execute("SELECT count(*) FROM saved").fetchone()[0], 1)
        result = repair(batch, [delivered])
        self.assertEqual(result, [missing, delivered])
        self.assertEqual(list(result[0]), list(missing))
        self.assertEqual(list(result[0]["meta"]), ["b", "a"])
        self.assertEqual(list(result[1]), list(delivered))
        with self.assertRaises(BatchBlocked):
            repair(batch, [])

    def test_changed_values_duplicates_and_extra_keys_are_not_losses(self):
        self.batch.seal(ROWS, retain=True)
        for delivery in (
            [["a", 20], ["b", 10], ROWS[2]],
            [["a", "10"], ROWS[1]],
            [ROWS[0], ROWS[0]],
            [ROWS[0], ROWS[1], ["d", 30]],
            [*ROWS, ["d", 40]],
            [["a", "private value"]],
        ):
            with self.subTest(delivery=delivery):
                with self.assertRaises(BatchBlocked) as exc:
                    repair(self.batch, delivery)
                self.assertNotIn("private value", str(exc.exception))
        self.assertEqual(self.versions(), 0)

    def test_rejected_source_leaves_no_partial_close(self):
        for bad in (
            [True, "not an integer key"],
            [None, 1],
            ["a", 11],
            ["x", float("nan")],
            ["x", {1: "number", "1": "text"}],
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.batch.seal([ROWS[0], bad], retain=True)
                with self.assertRaises(BatchBlocked):
                    self.batch.check(ROWS[:1])
        self.batch.seal(ROWS)
        self.assertEqual(self.batch.check(ROWS), ROWS)

    def test_reject_surrogates_before_json_can_change_their_value(self):
        invalid = "\ud83d\udca1"
        for value in (invalid, {invalid: 5}, {"text": [invalid]}):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                self.batch.seal([["a", value]], retain=True)
        valid = [["a", "\U0001f4a1"]]
        self.batch.seal(valid, retain=True)
        self.assertEqual(self.batch.check(valid), valid)
        with self.assertRaises(ValueError):
            self.batch.check([["a", invalid]])

    def test_empty_requires_its_own_close(self):
        self.batch.seal([], retain=True)
        self.assertEqual(self.batch.check([]), [])
        self.assertEqual(repair(self.batch, []), [])
        for other in (
            Batch(self.root, "refunds", DAY),
            Batch(self.root, "orders", "2026-01-03"),
        ):
            with self.assertRaises(BatchBlocked):
                other.check([])
            with self.assertRaises(BatchBlocked):
                repair(other, [])
            other.seal(ROWS, retain=True)
            self.assertCountEqual(repair(other, []), ROWS)
        self.assertEqual(self.batch.check([]), [])

    def test_frozen_source_and_retention(self):
        self.batch.seal(ROWS)
        other = Batch(self.root, "orders", DAY)
        other.seal(ROWS)
        with self.assertRaises(ValueError):
            other.seal(ROWS, retain=True)
        with self.assertRaises(ValueError):
            other.seal(ROWS[:1])
        with self.assertRaises(BatchBlocked):
            repair(other, ROWS[:1])
        self.assertEqual(other.check(ROWS), ROWS)
        with closing(sqlite3.connect(self.root / "source.db")) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM saved").fetchone()[0], 0)

    def test_check_only_close_never_stages_even_a_complete_delivery(self):
        self.batch.seal(ROWS)
        with self.assertRaises(BatchBlocked):
            repair(self.batch, ROWS)
        self.assertFalse((self.root / "staging.db").exists())
        self.assertFalse((self.root / "ledger.db.recovery").exists())
        self.assertEqual(self.batch.check(ROWS), ROWS)

    def test_corrupt_archive_cannot_supply_different_values(self):
        self.batch.seal(ROWS, retain=True)
        with closing(sqlite3.connect(self.root / "source.db")) as db, db:
            # Substitute a valid payload belonging to a different row.
            db.execute("UPDATE saved SET payload=(SELECT payload FROM saved LIMIT 1)")
        with self.assertRaises(BatchBlocked):
            repair(self.batch, [])
        self.assertEqual(self.versions(), 0)
        self.assertEqual(self.batch.check(ROWS), ROWS)

    def test_damaged_close_does_not_authorize_repair(self):
        self.batch.seal(ROWS, retain=True)
        with closing(sqlite3.connect(self.root / "source.db")) as db, db:
            db.execute("UPDATE closes SET entries='[]'")
        with self.assertRaises(BatchBlocked):
            self.batch.check([])
        with self.assertRaises(BatchBlocked):
            repair(self.batch, [])
        self.assertEqual(self.versions(), 0)

    def test_recheck_permissions_even_on_replay(self):
        self.batch.seal(ROWS, retain=True)
        for count in (0, 1):
            for gate in ("allowed", "fenced"):
                with self.subTest(gate=gate, versions=count):
                    with self.assertRaises(BatchBlocked):
                        repair(self.batch, ROWS[:1], **{gate: lambda: 1})
                    self.assertEqual(self.versions(), count)
            self.assertCountEqual(repair(self.batch, ROWS[:1]), ROWS)
        self.assertEqual(self.versions(), 1)

    def test_authority_revoked_at_commit(self):
        self.batch.seal(ROWS, retain=True)
        publish = SQLiteSink.publish
        authorized = True

        def revoke(*args, **kwargs):
            nonlocal authorized
            authorized = False
            publish(*args, **kwargs)

        with (
            patch.object(SQLiteSink, "publish", revoke),
            self.assertRaises(BatchBlocked),
        ):
            repair(self.batch, [], allowed=lambda: authorized)
        self.assertFalse(authorized)
        self.assertEqual(self.versions(), 0)
        self.assertCountEqual(repair(self.batch, []), ROWS)

    def test_simultaneous_conflicting_closes_keep_one_snapshot(self):
        start = Barrier(2, timeout=10)

        def close(rows):
            batch = Batch(self.root, "orders", DAY)
            start.wait()
            try:
                batch.seal(rows, retain=True)
            except ValueError:
                return None
            return rows

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(close, [ROWS, [["a", 99]]]))
        (winner,) = (rows for rows in outcomes if rows is not None)
        self.assertCountEqual(repair(self.batch, []), winner)

    def test_restart_after_staging_commit(self):
        self.batch.seal(ROWS, retain=True)
        proc = multiprocessing.get_context("spawn").Process(
            target=exit_after_publish, args=(self.root,)
        )
        proc.start()
        proc.join(20)
        if proc.is_alive():
            proc.kill()
            proc.join()
        self.assertEqual(proc.exitcode, 23)
        self.assertEqual(self.versions(), 1)
        self.assertCountEqual(repair(self.batch, ROWS[:1]), ROWS)
        self.assertEqual(self.versions(), 1)

    def test_recheck_damaged_stage(self):
        self.batch.seal(ROWS, retain=True)
        self.assertCountEqual(repair(self.batch, []), ROWS)
        with closing(sqlite3.connect(self.root / "staging.db")) as db, db:
            db.execute("DELETE FROM ms_items")
        with self.assertRaises(BatchBlocked):
            repair(self.batch, [])
        self.assertEqual(self.versions(), 1)
