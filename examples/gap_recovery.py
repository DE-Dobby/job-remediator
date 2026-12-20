"""Local synthetic file publications. Only the scheduler and ledger gates are simulated."""
import hashlib
import sqlite3
import tempfile
import time
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

from remediator import dependency_recovery as dr, gap_recovery as gaps

ZONE = ZoneInfo("Asia/Seoul")
WINDOW = dict(start=date(2026, 1, 1), end=date(2026, 1, 31), timezone=ZONE.key,
              now=datetime(2026, 2, 1, 1, tzinfo=ZONE), grace=timedelta(minutes=15), limit=3)


def total(inputs):
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE amounts(cents INTEGER)")
        db.executemany("INSERT INTO amounts VALUES (?)",
                       [(int(n),) for n in next(iter(inputs.values())).splitlines()])
        return str(db.execute("SELECT sum(cents) FROM amounts").fetchone()[0]).encode()


def batch(root, day, *, fetch=False):
    part = day.isoformat()
    source = ("archive", part)
    key = ("raw" if fetch else "sales", part)
    data = f"{day.day}\n20\n".encode()
    expected = data if fetch else str(day.day + 20).encode()
    since = time.time() - 5
    output = dr.File(root / f"{key[0]}-{part}", "v1", since)
    archive = root / f"archive-{part}"
    retained = None
    if fetch:
        archive.write_bytes(data)
    else:
        retained = dr.File(archive, "v1", since)
        dr.publish(source, retained, data)
    deps = () if fetch else (source,)
    run = dr.core.RunIdentity(key[0], "scheduled-" + part, 1, "airflow_task",
                              scheduler=dr.config.SCHEDULER, workflow_id="daily", task_id=key[0])
    retry = dr.Retry(run, day.toordinal(), deps, since + 120,
                     (lambda _: archive.read_bytes()) if fetch else total,
                     "recollect" if fetch else "recompute", deps)
    slot = gaps.Slot(key, datetime.combine(day + timedelta(days=1), datetime.min.time(), ZONE),
                     output, source, "v1", retained, retry)
    # Producer closed the partition and fenced prior writers. Marker means published.
    receipt = gaps.Receipt(key, "v1", "ready", "absent",
                           hashlib.sha256(data).hexdigest(), hashlib.sha256(expected).hexdigest(),
                           source)

    def probe(_):
        if output.marker.exists():
            return replace(receipt, publication="committed")
        return receipt

    return slot, probe, expected


@contextmanager
def simulated():
    with (patch.object(dr.ledger, "connect"), patch.object(dr.rerun_guard, "finish"),
          patch.object(dr.dispatch, "decision", return_value=dict(mode="auto", action="retry")),
          patch.object(dr.dispatch, "check", return_value=(True, "")),
          patch.object(dr, "_authorize", side_effect=lambda r, f, s: (r.decision_id, None))):
        yield


def experiment(root):
    rows = [batch(root, date(2026, 1, n), fetch=n == 7) for n in range(1, 31)]
    probes = {s.key: probe for s, probe, _ in rows}
    slots = [s for s, _, _ in rows]
    baseline = [s.retry.transform({s.source: s.retained.path.read_bytes()} if s.retained else {})
                for s in slots]
    assert baseline == [expected for _, _, expected in rows]
    for n, (slot, _, expected) in enumerate(rows, 1):
        if n not in (4, 7, 29):
            dr.publish(slot.key, slot.output, expected)

    def run():
        return gaps.reconcile(slots, lambda key: probes[key](key), execute=True, **WINDOW)

    with simulated():
        results = run()
        assert [s.output.path.read_bytes() for s in slots] == baseline
        assert all(f.state == "complete" for f in run())
    return [f for f in results if f.state == "done"]


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        for finding in experiment(Path(directory).resolve()):
            print(finding)
