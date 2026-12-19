"""Synthetic file/SQL experiment. Scheduler and ops DB are simulated in this process."""
import csv
import io
import json
import sqlite3
import tempfile
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from remediator import dependency_recovery as dr

DAY = "2026-01-01"
ORDERS, REFUNDS, NET, LOAD, OTHER = [(name, DAY) for name in
                                    ("orders", "refunds", "net", "load", "other")]
ORDER_DATA = b"day,cents\n2026-01-01,500\n2026-01-01,700\n"
REFUND_DATA = b"day,cents\n2026-01-01,200\n"
EXPECTED = {NET: b"1000", LOAD: b"2026-01-01,1000\n", OTHER: b"independent"}


def aggregate(inputs):
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE amounts(day TEXT, cents INTEGER)")
        for key, sign in [(ORDERS, 1), (REFUNDS, -1)]:
            rows = list(csv.DictReader(io.StringIO(inputs[key].decode())))
            if not rows or any(row["day"] != DAY for row in rows):
                raise ValueError("wrong business day")
            db.executemany("INSERT INTO amounts VALUES (?,?)",
                           [(r["day"], sign * int(r["cents"])) for r in rows])
        total, = db.execute("SELECT sum(cents) FROM amounts WHERE day=?", (DAY,)).fetchone()
        return str(total).encode()


def load(inputs):
    return f"{DAY},{int(inputs[NET])}\n".encode()


def registration(root, since):
    files = {k: dr.File(root / k[0], "v2", since)
             for k in (ORDERS, REFUNDS, NET, LOAD, OTHER)}
    jobs, steps = {}, []
    for i, (key, deps, fn) in enumerate([
        (NET, (ORDERS, REFUNDS), aggregate), (LOAD, (NET,), load),
        (OTHER, (), lambda _: b"independent"),
    ], 1):
        run = dr.core.RunIdentity(key[0], "scheduled-" + DAY, 1, "airflow_task",
                                  scheduler=dr.config.SCHEDULER, workflow_id="daily", task_id=key[0])
        jobs[key] = dr.Retry(run, i, deps, since + 30, fn)
        steps.append(dict(job=key[0], partition=DAY,
                          requires=[dict(job=j, partition=p) for j, p in deps]))
    return root / "ticks.db", steps, jobs, files


def experiment(case, gated):
    with tempfile.TemporaryDirectory() as tmp:
        journal, steps, jobs, files = registration(Path(tmp).resolve(), time.time() - 1)
        attempts, successes, alerts = Counter(), Counter(), []
        published = Counter()
        write = dr.publish

        def counted(key, file, data):
            write(key, file, data)
            published[key] += 1
        held = set()
        invalid = 0
        completions = {}
        started = time.perf_counter()
        for turn in range(6):
            if turn == 0:
                dr.publish(REFUNDS, files[REFUNDS], REFUND_DATA)
                if case == "partial":
                    files[NET].path.write_bytes(b"10")
            if turn == 1 and case == "failed":
                dr.publish(ORDERS, files[ORDERS], None)
            if (turn == 3 and case in ("late", "partial", "old")) or (turn == 1 and case == "early"):
                dr.publish(ORDERS, files[ORDERS], ORDER_DATA)
                if case == "old":
                    marker = files[ORDERS].marker
                    marker.write_text(marker.read_text().replace("v2", "v1"))
            if turn == 5:
                # Compress the deadline, without sleeping or moving the machine clock.
                jobs = {k: dr.Retry(j.run, j.decision_id, j.requires, time.time(), j.transform)
                        for k, j in jobs.items()}
            if gated:
                def claim(retry, output, stack):
                    attempts[(retry.run.job, DAY)] += 1
                    return retry.decision_id, None

                with patch.object(dr, "publish", counted), patch.object(dr, "_authorize", claim), \
                        patch.object(dr.rerun_guard, "finish"), \
                        patch.object(dr, "_alert", lambda k, r, why: alerts.append(why)):
                    states = dr.tick(journal, steps, jobs, files)
                for key, result in states.items():
                    if result.state == "held":
                        held.add(key)
                    if result.state == "done":
                        successes[key] = 1
            else:
                for key, job in jobs.items():
                    if successes[key] or key in held:
                        continue
                    attempts[key] += 1
                    try:
                        inputs = {k: dr._read(k, files[k])[0] for k in job.requires}
                        if None in inputs.values():
                            raise ValueError("not ready")
                        counted(key, files[key], job.transform(inputs))
                        successes[key] += 1
                    except (ValueError, FileExistsError):
                        if attempts[key] == 2:
                            held.add(key)
                            alerts.append("exhausted")
            for k in successes:
                completions.setdefault(k, turn)
        elapsed = time.perf_counter() - started
        for key, value in EXPECTED.items():
            if successes[key] and dr._read(key, files[key])[0] != value:
                invalid += 1
        return dict(case=case, policy="tick" if gated else "fixed", attempts=sum(attempts.values()),
                    correct=sum(successes.values()) - invalid, invalid=invalid,
                    wasted=sum(attempts.values()) - sum(successes.values()),
                    duplicates=sum(max(0, n-1) for n in published.values()),
                    missing=len(jobs)-len(successes), held=len(held), alerts=len(alerts),
                    retries=sum(max(0, n-1) for n in attempts.values()),
                    load_tick=completions.get(LOAD), other_tick=completions.get(OTHER),
                    elapsed_ms=round(elapsed * 1000, 2))


if __name__ == "__main__":
    for scenario in ("early", "late", "failed", "timeout", "old", "partial"):
        for policy in (False, True):
            print(json.dumps(experiment(scenario, policy)))
