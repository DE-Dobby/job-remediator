import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

from examples.history_recovery import NOW, demo, local_policy, registration, reviewed_example, total
from remediator.history_recovery import recover


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.book = self.root / "cases"
        self.db = self.root / "journal"
        reviewed_example(self.root, self.book)
        self.reg = registration(self.root)
        self.item = self.reg.incident
        self.marker = self.reg.source.with_suffix(".in.commit")

    def retry(self, reg=None, clock=lambda: NOW):
        return recover(self.book, self.db, self.item, reg or self.reg, enabled=True, clock=clock)

    def test_example(self):
        folder = self.root / "example"
        folder.mkdir()
        self.assertEqual(demo(folder)["with_history"].state, "done")

    def test_month_with_and_without_precedent(self):
        empty = self.root / "empty"
        empty.touch()
        original = self.book.read_bytes()
        for offset in range(29):
            now = NOW + timedelta(days=offset)
            reg = registration(self.root, now)
            for path, expected in ((empty, "held"), (self.book, "done")):
                result = recover(path, self.db, reg.incident, reg, enabled=True, clock=lambda: now)
                self.assertEqual(result.state, expected)
                self.assertEqual(reg.output.exists(), expected == "done")
            self.assertEqual(int(reg.output.read_bytes()), now.day + 4)
        self.assertEqual(self.book.read_bytes(), original)

    def test_disabled_and_mismatched(self):
        self.assertEqual(recover(self.book, self.db, self.item, self.reg).reason, "disabled")
        for field in ("version", "error_code", "write_state", "partition"):
            changed = replace(self.item, **{field: "other"})
            self.assertEqual(self.retry(replace(self.reg, incident=changed)).state, "held")
        self.assertFalse(self.db.exists())

    def test_history(self):
        case, conf = map(json.loads, self.book.read_text().splitlines())
        other = dict(case, case_id="second")
        result = dict(conf, case_id="second")
        for lines in ([], [case], [dict(case, later_success=True)],
                      [case, dict(conf, reviewed=False)], [case, dict(conf, applied=False)],
                      [case, dict(conf, input_ref="another")],
                      [case, dict(conf, confirmed_at=(NOW + timedelta(hours=1)).isoformat())],
                      [dict(case, occurred_at=(NOW - timedelta(days=91)).isoformat()), conf],
                      [case, conf, conf], [case, conf, other, result],
                      [case, conf, other, dict(result, same_input_result="unresolved")],
                      [case, conf, dict(other, action="restore_source"), result],
                      [dict(case, action="echo"), conf], [dict(case, input_size=200), conf],
                      *([dict(case, **{k: "changed"}), conf] for k in vars(self.item.scope))):
            with self.subTest(lines=lines):
                self.book.write_text("\n".join(map(json.dumps, lines)))
                self.assertEqual(self.retry().state, "held")
        self.assertFalse(self.db.exists())

    def test_source(self):
        signal = json.loads(self.marker.read_bytes())
        for change in (dict(input_ref="2026-01-02:v1"), dict(complete=False),
                       dict(run="failed"), dict(producer="other"), dict(sha256="wrong"),
                       dict(observed_at=(NOW - timedelta(hours=1)).isoformat()),
                       dict(observed_at=(NOW + timedelta(seconds=1)).isoformat())):
            self.marker.write_text(json.dumps(dict(signal, **change)))
            self.assertEqual(self.retry().state, "held")
        self.marker.write_text(json.dumps(signal))
        self.reg.source.unlink()
        self.assertEqual(self.retry().state, "held")
        self.assertFalse(self.db.exists())

    def test_policy(self):
        permit = local_policy(self.item)
        for change in (dict(paused=True), dict(approved=False), dict(stopped=True),
                       dict(retries_left=0), dict(safe_to_retry=False),
                       dict(due_at=NOW + timedelta(seconds=1))):
            policy = Mock(return_value=replace(permit, **change))
            self.assertEqual(self.retry(replace(self.reg, policy=policy)).state, "held")
        self.assertEqual(self.retry(clock=lambda: self.item.deadline).state, "held")
        self.assertFalse(self.db.exists())

    def test_stop_at_dispatch(self):
        permit = local_policy(self.item)
        policy = Mock(side_effect=[permit, replace(permit, stopped=True)])
        transform = Mock()
        self.assertEqual(self.retry(replace(self.reg, policy=policy, transform=transform)).state, "held")
        transform.assert_not_called()

    def test_expired_before_publish(self):
        clock = Mock(side_effect=[NOW] * 5 + [self.item.deadline])
        self.assertEqual(self.retry(clock=clock).reason, "outside retry window")
        self.assertFalse(self.reg.output.exists())

    def test_prior_write(self):
        self.reg.output.write_bytes(b"partial")
        self.assertEqual(self.retry().state, "held")
        self.assertEqual(self.reg.output.read_bytes(), b"partial")

    def test_changed_during_transform(self):
        def change(data):
            self.reg.source.write_bytes(b"other")
            return total(data)

        self.assertEqual(self.retry(replace(self.reg, transform=change)).state, "held")
        self.assertFalse(self.reg.output.exists())

    def test_crash_and_restart(self):
        with self.assertRaises(KeyboardInterrupt):
            self.retry(replace(self.reg, transform=Mock(side_effect=KeyboardInterrupt)))
        self.assertEqual(self.retry().state, "held")
        self.assertFalse(self.reg.output.exists())

    def test_uncertain_publication(self):
        original = self.book.read_bytes()
        verify = Mock(side_effect=[True, False])
        self.assertEqual(self.retry(replace(self.reg, verify=verify)).state, "held")
        self.assertEqual(self.book.read_bytes(), original)
        self.assertTrue(self.reg.output.exists())
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT state FROM history_runs").fetchone(), ("held",))

    def test_race_and_restart(self):
        transform = Mock(side_effect=total)
        reg = replace(self.reg, transform=transform)
        with ThreadPoolExecutor(4) as pool:
            outcomes = list(pool.map(lambda _: self.retry(reg), range(4)))
        self.assertEqual(sum(r.state == "done" for r in outcomes), 1)
        transform.assert_called_once()
        self.reg.output.unlink()
        zone = timezone(timedelta(hours=9))
        self.assertEqual(self.retry(clock=lambda: NOW.astimezone(zone)).state, "held")
        with closing(sqlite3.connect(self.db)) as db:
            row = db.execute("SELECT state,input_ref,evidence FROM history_runs").fetchone()
            self.assertEqual(row, ("done", self.item.input_ref, '["first"]'))
