"""A reviewed daily retry and a synthetic, offline SQL comparison."""
import json
import sqlite3
import tempfile
import time
from collections import Counter
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from remediator import dependency_recovery as dr
from remediator.reprocessing_plan import load_spec, plan

SPEC = Path(__file__).with_name("net.json")


def registration(root, day, since, deadline, run, decision_id, transform):
    """Trusted caller supplies one failed net attempt and its immutable contract."""
    orders, refunds, net = [(name, day) for name in ("orders", "refunds", "net")]
    files = {k: dr.File(root / f"{k[0]}-{day}-v2", "v2", since)
             for k in (orders, refunds, net)}
    retry = dr.Retry(run, decision_id, (orders, refunds), deadline, transform,
                     action="recompute", causes=(orders,))
    result = plan(load_spec(SPEC), "orders", [day], "corrected")
    if result["status"] != "planned":
        raise ValueError(result)
    return root / "journal", result["steps"], {net: retry}, files


DAYS = [(date(2023, 12, 1) + timedelta(days=i)).isoformat() for i in range(62)]


def full(rows):
    """All materialized outputs, independently of the graph or selected partitions."""
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE amounts(d TEXT PRIMARY KEY, orders INT, refunds INT)")
        db.executemany("INSERT INTO amounts VALUES (?, ?, ?)", rows)
        return Counter(db.execute("""
          WITH daily AS (SELECT d, orders-refunds AS n FROM amounts),
          rolling AS (SELECT d, sum(n) OVER (ORDER BY d ROWS 6 PRECEDING) AS n,
                             row_number() OVER (ORDER BY d) AS i FROM daily)
          SELECT 'net', d, n FROM daily
          UNION ALL SELECT 'month', substr(d,1,7), sum(n) FROM daily GROUP BY 2
          UNION ALL SELECT 'week', d, n FROM rolling WHERE i >= 7
          UNION ALL SELECT 'other', d, refunds FROM amounts
        """))


def encode(day, n):
    return f"{day},{n}".encode()


def decode(key, data):
    day, n = data.decode().split(",")
    if day != key[1]:
        raise ValueError("wrong business date")
    return int(n)


def compare(root, corrections):
    spec = load_spec(SPEC)
    spec["jobs"].update(month=dict(grain="month", depends_on={"net": "month"}),
                        week=dict(grain="day", depends_on={"net": {"rolling": 7}}),
                        other=dict(grain="day", depends_on={"refunds": "same"}))
    result = plan(spec, "orders", list(corrections), "corrected")
    assert result["status"] == "planned", result
    rows = [(d, 500 + i, 100 + i % 5) for i, d in enumerate(DAYS)]
    revised = [(d, n + corrections.get(d, 0), r) for d, n, r in rows]
    before, expected = full(rows), full(revised)
    changed = {(j, d) for j, d, _ in expected - before}
    since = time.time() - 1
    files, jobs, calls = {}, {}, []

    def generation(key, version):
        return dr.File(root / "-".join((*key, version)), version, since)

    for j, d, n in before.elements():
        key = j, d
        files[key] = generation(key, "old")
        dr.publish(key, files[key], encode(d, n))
    for d, n, r in revised:
        for j, value in (("orders", n), ("refunds", r)):
            key = j, d
            files[key] = generation(key, "current")
            dr.publish(key, files[key], encode(d, value))

    def snapshot():
        return {p: (p.stat().st_mtime_ns, p.read_bytes()) for p in old}

    old = list(root.iterdir())
    frozen = snapshot()

    # Independent fixture of reviewed attempts. No registration is built from steps.
    def register(key, deps, causes):
        def transform(inputs):
            calls.append(key)
            assert all(k in calls for k in deps if k in jobs)
            value = sum((-1 if k[0] == "refunds" else 1) * decode(k, v)
                        for k, v in inputs.items())
            return encode(key[1], value)

        run = dr.core.RunIdentity(key[0], "fixture-" + key[1], 1, "airflow_task")
        jobs[key] = dr.Retry(run, len(jobs) + 1, deps, since + 120, transform,
                             "recompute", causes)
        files[key] = generation(key, "new")

    for d in sorted(corrections):
        register(("net", d), (("orders", d), ("refunds", d)), (("orders", d),))
    for j, d, _ in sorted(before):
        if j in ("week", "month"):
            days = (DAYS[DAYS.index(d)-6:DAYS.index(d)+1] if j == "week"
                    else [x for x in DAYS if x.startswith(d)])
            deps = tuple(("net", x) for x in days)
            causes = tuple(k for k in deps if k[1] in corrections)
            if causes:
                register((j, d), deps, causes)

    # Synthetic decisions only. Real sensors call tick without these patches.
    with patch.object(dr, "_authorize", side_effect=lambda r, *_: (r.decision_id, None)), \
            patch.object(dr.rerun_guard, "finish"), patch.object(dr, "_alert"):
        for _ in range(2):
            states = dr.tick(root / "journal", result["steps"], jobs, files)
            assert all(s.state == "done" for s in states.values()), states
    assert snapshot() == frozen
    assert calls == [(s["job"], s["partition"]) for s in result["steps"]]
    assert Counter(calls) == Counter(jobs.keys())
    actual = Counter()
    for j, d, _ in before.elements():
        key = j, d
        data, reason = dr._read(key, files[key])
        assert not reason, reason
        actual[j, d, decode(key, data)] += 1
    expected_keys = Counter((j, d) for j, d, _ in expected.elements())
    actual_keys = Counter((j, d) for j, d, _ in actual.elements())
    missing = (expected_keys - actual_keys).total()
    duplicates = (actual_keys - expected_keys).total()
    wrong = (expected - actual).total() - missing
    assert actual == expected and changed <= jobs.keys()
    return dict(full=expected.total(), changed=len(changed), calls=len(calls),
                extra=len(jobs.keys() - changed), held=sum(s.state == "held" for s in states.values()),
                missing=missing, duplicates=duplicates, wrong=wrong, executed=calls)


if __name__ == "__main__":
    for changes in ({"2023-12-15": 50}, {"2023-12-31": 50},
                    {"2023-12-15": 50, "2023-12-16": -50}):
        with tempfile.TemporaryDirectory() as tmp:
            print(json.dumps(compare(Path(tmp).resolve(), changes)))
