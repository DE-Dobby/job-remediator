"""Exercise the byte exchange between separate producer and consumer stores."""

import json
import multiprocessing
import os
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from remediator.batch import Batch, BatchBlocked
from remediator.source import fingerprint

JOB = "orders"
DAY = "2026-03-01"
ROWS = [["z", "first value"], ["2", "second value"], [2, "last value"]]


def permit():
    return True


def pack(data):
    return json.dumps(data).encode()


def repair(batch, rows):
    return batch.repair(rows, allowed=permit, fenced=permit)


def receive_and_stop(root, pipe):
    """The child has only a consumer path and a byte stream to its producer."""

    def exchange(request):
        pipe.send_bytes(request)
        return pipe.recv_bytes()

    batch = Batch(root, JOB, DAY, exchange=exchange)
    if repair(batch, ROWS[1:]) == ROWS:
        os._exit(23)  # Crash between staging and the application's own write.


class BatchExchangeTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.producer = Path(tmp.name) / "producer"
        self.consumer = Path(tmp.name) / "consumer"
        self.sender = Batch(self.producer, JOB, DAY)
        self.receiver = Batch(self.consumer, JOB, DAY, exchange=self.exchange)
        self.requests = []

    def exchange(self, request):
        self.assertIs(type(request), bytes)
        self.requests.append(json.loads(request))
        reply = self.sender.respond(request, allowed=permit)
        self.assertIs(type(reply), bytes)
        return reply

    def operations(self):
        return [r["op"] for r in self.requests]

    def test_complete_delivery_uses_constant_size_confirmation(self):
        rows = [[str(i), i] for i in range(1000)]
        self.sender.seal(rows, retain=True)
        self.assertEqual(repair(self.receiver, rows), rows)
        (request,) = self.requests
        self.assertEqual(len(request["have"]), 64)
        reply = self.sender.respond(pack(request), allowed=permit)
        self.assertIsNone(json.loads(reply)["record"][0])
        self.assertLess(len(reply), 512)
        self.assertEqual(self.receiver.check(reversed(rows)), rows[::-1])
        full = self.sender.respond(pack(self.requests[-1]), allowed=permit)
        self.assertEqual(len(json.loads(json.loads(full)["record"][0])), len(rows))

    def test_compact_reply_cannot_validate_a_different_delivery(self):
        self.sender.seal(ROWS, retain=True)
        self.receiver.check(ROWS)
        reply = self.sender.respond(pack(self.requests[0]), allowed=permit)
        receiver = Batch(self.consumer, JOB, DAY, exchange=lambda _: reply)
        for delivery in (
            [],
            ROWS[:1],
            ROWS[::-1],
            [*ROWS, ROWS[0]],
            [["z", 0], *ROWS[1:]],
        ):
            with self.subTest(received=delivery), self.assertRaises(BatchBlocked):
                repair(receiver, delivery)
        self.assertFalse((self.consumer / "staging.db").exists())

    def test_sender_still_supports_a_full_manifest_request(self):
        self.sender.seal(ROWS)
        self.receiver.check(ROWS)
        request = self.requests[0].copy()
        request.pop("have")
        reply = self.sender.respond(pack(request), allowed=permit)
        self.assertIsInstance(json.loads(reply)["record"][0], str)
        receiver = Batch(self.consumer, JOB, DAY, exchange=lambda _: reply)
        self.assertEqual(receiver.check(ROWS), ROWS)

    def test_check_only_close_contains_no_rows(self):
        self.sender.seal(ROWS)
        self.assertEqual(self.receiver.check(reversed(ROWS)), ROWS[::-1])
        self.assertEqual(self.operations(), ["close"])
        reply = self.sender.respond(pack(self.requests[0]), allowed=permit)
        self.assertNotIn("rows", json.loads(reply))
        self.assertNotIn(b"first value", reply)
        with self.assertRaises(BatchBlocked):
            self.receiver.check([])
        with self.assertRaises(BatchBlocked):
            repair(self.receiver, ROWS)
        self.assertNotIn("rows", self.operations())
        self.assertFalse((self.consumer / "source.db").exists())
        self.assertFalse((self.consumer / "staging.db").exists())
        self.assertFalse((self.consumer / "receipts.db").exists())

    def test_only_missing_typed_key_crosses_the_exchange(self):
        self.sender.seal(ROWS, retain=True)
        self.assertEqual(repair(self.receiver, ROWS[::2]), ROWS)
        self.assertEqual(self.operations(), ["close", "rows"])
        self.assertEqual(self.requests[1]["keys"], [fingerprint(json.dumps("2"))])
        reply = self.sender.respond(pack(self.requests[1]), allowed=permit)
        self.assertIn(b"second value", reply)
        self.assertNotIn(b"first value", reply)
        self.assertNotIn(b"last value", reply)
        self.assertFalse((self.consumer / "source.db").exists())
        self.assertFalse((self.producer / "staging.db").exists())
        self.requests.clear()
        self.assertEqual(repair(self.receiver, ROWS[::-1]), ROWS[::-1])
        self.assertEqual(self.operations(), ["close"])

    def test_empty_close_and_empty_delivery_are_distinct(self):
        self.sender.seal([], retain=True)
        self.assertEqual(repair(self.receiver, []), [])
        self.assertEqual(self.operations(), ["close"])
        next_day = "2026-03-02"
        other = Batch(self.producer, JOB, next_day, key="id")
        rows = [{"id": "z", "a": 4}, {"id": "c", "a": 1}]
        other.seal(rows, retain=True)
        receiver = Batch(
            self.consumer,
            JOB,
            next_day,
            key="id",
            exchange=lambda req: other.respond(req, allowed=permit),
        )
        result = repair(receiver, [])
        self.assertEqual(result, rows)
        self.assertEqual(list(result[0]), ["id", "a"])

    def test_exchange_endpoint_cannot_act_as_producer(self):
        self.sender.seal(ROWS)
        self.receiver.check(ROWS)
        with self.assertRaises(BatchBlocked):
            self.receiver.seal(ROWS)
        with self.assertRaises(BatchBlocked):
            self.receiver.respond(pack(self.requests[0]), allowed=permit)
        self.assertFalse((self.consumer / "source.db").exists())

    def test_unauthorized_or_misdirected_requests_are_refused(self):
        self.sender.seal(ROWS, retain=True)
        repair(self.receiver, [])
        for request in self.requests:
            with self.subTest(op=request["op"]), self.assertRaises(BatchBlocked):
                self.sender.respond(pack(request), allowed=lambda: 1)
            for field, value in (
                ("job", "another"),
                ("day", "2026-03-02"),
                ("key", 1),
                ("key", False),
                ("v", 2),
                ("v", True),
            ):
                with (
                    self.subTest(op=request["op"], field=field),
                    self.assertRaises(BatchBlocked),
                ):
                    self.sender.respond(pack(request | {field: value}), allowed=permit)
        changed = self.requests[1] | {"checksum": "old close"}
        with self.assertRaises(BatchBlocked):
            self.sender.respond(pack(changed), allowed=permit)

    def test_sender_only_serves_distinct_keys_in_its_close(self):
        self.sender.seal(ROWS, retain=True)
        repair(self.receiver, ROWS[1:])
        rows_request = self.requests[1]
        for keys in ([], rows_request["keys"] * 2, [fingerprint("unknown")]):
            with self.subTest(keys=keys), self.assertRaises(BatchBlocked):
                self.sender.respond(pack(rows_request | {"keys": keys}), allowed=permit)

    def test_sender_checks_read_permission_again_before_reply(self):
        self.sender.seal(ROWS, retain=True)
        repair(self.receiver, [])
        for request in self.requests:
            permissions = iter([True, False])
            with self.subTest(op=request["op"]), self.assertRaises(BatchBlocked):
                self.sender.respond(
                    pack(request), allowed=lambda seq=permissions: next(seq, False)
                )

    def test_restart_cannot_switch_to_a_different_producer_order(self):
        self.sender.seal(ROWS, retain=True)
        self.assertEqual(repair(self.receiver, []), ROWS)
        alternate = Batch(self.producer.parent / "other", JOB, DAY)
        alternate.seal(reversed(ROWS), retain=True)
        receiver = Batch(
            self.consumer,
            JOB,
            DAY,
            exchange=lambda request: alternate.respond(request, allowed=permit),
        )
        with self.assertRaises(BatchBlocked):
            repair(receiver, [])
        self.assertEqual(repair(self.receiver, []), ROWS)

    def test_check_respects_pinned_close_without_writing_a_new_receipt(self):
        self.sender.seal(ROWS, retain=True)
        self.assertEqual(repair(self.receiver, []), ROWS)
        receipts = self.consumer / "receipts.db"
        before = receipts.read_bytes()
        alternate = self.producer.parent / "other"
        changed = [["z", "later value"]]

        def checked(day):
            producer = Batch(alternate, JOB, day)
            producer.seal(changed, retain=True)
            receiver = Batch(
                self.consumer,
                JOB,
                day,
                exchange=lambda req: producer.respond(req, allowed=permit),
            )
            return receiver.check(changed)

        with self.assertRaises(BatchBlocked):
            checked(DAY)
        self.assertEqual(checked("2026-03-02"), changed)
        self.assertEqual(self.receiver.check(ROWS), ROWS)
        self.assertEqual(receipts.read_bytes(), before)

    def test_access_checks_precede_transport(self):
        self.sender.seal(ROWS, retain=True)
        with self.assertRaises(BatchBlocked):
            self.receiver.repair([], allowed=lambda: False, fenced=permit)
        with self.assertRaises(BatchBlocked):
            self.receiver.repair([], allowed=permit, fenced=lambda: False)
        self.assertEqual(self.requests, [])

    def test_revocation_during_resupply_prevents_staging(self):
        self.sender.seal(ROWS, retain=True)

        def still_owner():
            return "rows" not in self.operations()

        with self.assertRaises(BatchBlocked):
            self.receiver.repair([], allowed=permit, fenced=still_owner)
        self.assertIn("rows", self.operations())
        self.assertFalse((self.consumer / "staging.db").exists())

    def test_invalid_delivery_never_requests_archive_rows(self):
        self.sender.seal(ROWS, retain=True)
        for delivery in ([ROWS[0], ROWS[0]], [["z", "changed"]], [["new", 1]]):
            with self.subTest(rows=delivery), self.assertRaises(BatchBlocked):
                repair(self.receiver, delivery)
        self.assertNotIn("rows", self.operations())

    def test_transport_failure_never_uses_a_matching_local_source(self):
        Batch(self.consumer, JOB, DAY).seal(ROWS, retain=True)

        def unavailable(_):
            raise TimeoutError("private connection detail")

        receiver = Batch(self.consumer, JOB, DAY, exchange=unavailable)
        with self.assertRaises(BatchBlocked) as exc:
            receiver.check(ROWS)
        self.assertNotIn("private connection detail", str(exc.exception))
        with self.assertRaises(BatchBlocked):
            repair(receiver, [])
        self.assertFalse((self.consumer / "staging.db").exists())

    def test_lost_reply_cannot_fall_back_to_local_rows_or_old_stage(self):
        self.sender.seal(ROWS, retain=True)
        Batch(self.consumer, JOB, DAY).seal(ROWS, retain=True)
        self.assertEqual(repair(self.receiver, []), ROWS)

        def lose_rows(request):
            response = self.exchange(request)
            if json.loads(request)["op"] == "rows":
                raise TimeoutError
            return response

        receiver = Batch(self.consumer, JOB, DAY, exchange=lose_rows)
        with self.assertRaises(BatchBlocked):
            repair(receiver, ROWS[1:])
        self.assertEqual(repair(self.receiver, ROWS[1:]), ROWS)

    def test_lost_first_response_retries_the_same_missing_keys(self):
        self.sender.seal(ROWS, retain=True)

        def lose_once(request):
            result = self.exchange(request)
            if self.operations() == ["close", "rows"]:
                raise TimeoutError
            return result

        receiver = Batch(self.consumer, JOB, DAY, exchange=lose_once)
        self.assertEqual(repair(receiver, ROWS[:1]), ROWS)
        self.assertEqual(self.operations(), ["close", "rows", "rows"])
        self.assertEqual(self.requests[1], self.requests[2])

    def test_no_local_fallback_on_missing_producer_archive(self):
        self.sender.seal(ROWS, retain=True)
        Batch(self.consumer, JOB, DAY).seal(ROWS, retain=True)
        with closing(sqlite3.connect(self.producer / "source.db")) as db, db:
            db.execute("DELETE FROM saved")
        with self.assertRaises(BatchBlocked):
            repair(self.receiver, ROWS[1:])
        self.assertFalse((self.consumer / "staging.db").exists())

    def test_reject_wrong_or_corrupt_close(self):
        self.sender.seal(ROWS, retain=True)
        self.receiver.check(ROWS)
        raw = self.sender.respond(pack(self.requests[0]), allowed=permit)
        reply = json.loads(raw)
        forged = list(reply["record"])
        forged[0] = "[]"
        for response in (
            b"",
            raw[:-1],
            pack(reply | {"job": "another"}),
            pack(reply | {"day": "2026-03-02"}),
            pack(reply | {"key": 1}),
            pack(reply | {"key": False}),
            pack(reply | {"v": True}),
            pack(reply | {"op": "rows"}),
            pack(reply | {"record": forged}),
        ):
            receiver = Batch(self.consumer, JOB, DAY, exchange=lambda _, r=response: r)
            with self.subTest(size=len(response)), self.assertRaises(BatchBlocked):
                receiver.check(ROWS)

    def test_reject_wrong_incomplete_or_corrupt_resupply(self):
        self.sender.seal(ROWS, retain=True)

        def intercept(request):
            response = self.exchange(request)
            if json.loads(request)["op"] == "rows":
                return pack(modify(json.loads(response)))
            return response

        def alter_payload(reply):
            reply["rows"][0][1] = json.dumps([False, ["z", "altered"]])
            return reply

        receiver = Batch(self.consumer, JOB, DAY, exchange=intercept)
        for modify in (
            lambda r: r | {"checksum": "different close"},
            lambda r: r | {"day": "2026-03-02"},
            lambda r: r | {"rows": []},
            lambda r: r | {"rows": r["rows"] * 2},
            alter_payload,
        ):
            with self.subTest(case=modify), self.assertRaises(BatchBlocked):
                repair(receiver, ROWS[1:])
        self.assertFalse((self.consumer / "staging.db").exists())
        self.assertEqual(repair(self.receiver, ROWS[1:]), ROWS)

    def test_sender_archive_damage_cannot_reach_consumer(self):
        self.sender.seal(ROWS, retain=True)
        with closing(sqlite3.connect(self.producer / "source.db")) as db, db:
            db.execute("UPDATE saved SET payload=(SELECT payload FROM saved LIMIT 1)")
        with self.assertRaises(BatchBlocked):
            repair(self.receiver, [])
        self.assertEqual(self.requests[-1]["op"], "rows")
        with self.assertRaises(BatchBlocked):
            self.sender.respond(pack(self.requests[-1]), allowed=permit)
        self.assertFalse((self.consumer / "staging.db").exists())

    def test_receiver_process_restart_over_a_byte_pipe(self):
        self.sender.seal(ROWS, retain=True)
        context = multiprocessing.get_context("spawn")
        producer_end, consumer_end = context.Pipe()
        proc = context.Process(
            target=receive_and_stop, args=(self.consumer, consumer_end)
        )
        proc.start()
        consumer_end.close()
        try:
            with producer_end:
                for _ in range(2):
                    self.assertTrue(producer_end.poll(10))
                    producer_end.send_bytes(self.exchange(producer_end.recv_bytes()))
            proc.join(10)
            self.assertEqual(proc.exitcode, 23)
        finally:
            if proc.is_alive():
                proc.kill()
                proc.join()
        self.assertEqual(repair(self.receiver, ROWS[1:]), ROWS)
        self.assertFalse((self.consumer / "source.db").exists())
        with closing(sqlite3.connect(self.consumer / "staging.db")) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM ms_versions").fetchone()[0], 1
            )
