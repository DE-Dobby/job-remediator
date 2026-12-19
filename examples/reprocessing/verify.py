"""Compare planned partition replacements with independent full SQL results."""
import json
import sqlite3
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

from remediator.reprocessing_plan import load_spec, plan


def full(db):
    # Dense fixture, exactly one order total and user count per business day.
    rows = db.execute("""
        WITH daily AS (
            SELECT d, amount * 2 AS sales, users + 1 AS stats FROM raw
        ), windows AS (
            SELECT *, sum(sales) OVER (ORDER BY d ROWS 6 PRECEDING) AS recent,
                   row_number() OVER (ORDER BY d) AS n FROM daily
        )
        SELECT 'orders', d, amount FROM raw
        UNION ALL SELECT 'users', d, users FROM raw
        UNION ALL SELECT 'daily_sales', d, sales FROM daily
        UNION ALL SELECT 'user_stats', d, stats FROM daily
        UNION ALL SELECT 'monthly_sales', substr(d,1,7), sum(sales)
                  FROM daily GROUP BY substr(d,1,7)
        UNION ALL SELECT 'last7', d, recent FROM windows WHERE n >= 7
        UNION ALL SELECT 'dashboard', d, sales + recent + stats FROM windows WHERE n >= 7
    """)
    return {(job, key): value for job, key, value in rows}


def verify(periods, corrections, mode, *, cancel=False):
    spec = load_spec(Path(__file__).with_name("dashboard.json"))
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE raw(d TEXT PRIMARY KEY, amount INTEGER, users INTEGER)")
        for i in range(122):
            day = date(2023, 12, 1) + timedelta(days=i)
            db.execute("INSERT INTO raw VALUES (?, ?, ?)", (day.isoformat(), i + 1, i % 13))
        partial = full(db)
        for i, day in enumerate(corrections):
            delta = -17 if cancel and i == 1 else 17
            db.execute("UPDATE raw SET amount = amount + ? WHERE d = ?", (delta, day))
            if mode == "corrected":
                partial["orders", day] += delta
        expected = full(db)
        needed = {key for key in expected if expected[key] != partial[key]}
        result = plan(spec, "orders", periods, mode)
        assert result["status"] == "planned", result
        runs = []
        for step in result["steps"]:
            job, day = key = step["job"], step["partition"]
            inputs = [partial[r["job"], r["partition"]] for r in step["requires"]]
            if job == "orders":
                value, = db.execute("SELECT amount FROM raw WHERE d = ?", (day,)).fetchone()
            elif job == "daily_sales":
                value = inputs[0] * 2
            elif job in ("monthly_sales", "last7", "dashboard"):
                value = sum(inputs)
            else:
                raise AssertionError(job)
            partial[key] = value
            runs.append(key)
    return dict(mode=mode, periods=periods, full_keys=len(expected), changed=len(needed),
                runs=len(runs), missing=len(needed - set(runs)), extra=len(set(runs) - needed),
                duplicates=len(runs) - len(set(runs)), unnecessary=len(runs) - len(set(runs) & needed),
                keys_equal=partial.keys() == expected.keys(), values_equal=partial == expected)


def trials():
    for periods, corrections in [
        (["2023-12-15"], ["2023-12-15"]),
        (["2023-12-31"], ["2023-12-31"]),
        (["2023-12-30..2024-01-01", "2023-12-31", "2024-02-29"],
         ["2023-12-30", "2023-12-31", "2024-01-01", "2024-02-29"]),
    ]:
        for mode in ("corrected", "recollect"):
            yield verify(periods, corrections, mode)


def cancellation():
    days = ["2023-12-20", "2023-12-21"]
    return verify(days, days, "corrected", cancel=True)


if __name__ == "__main__":
    for report in trials():
        print(json.dumps(report))
        assert report["keys_equal"] and report["values_equal"]
        assert report["changed"] == report["runs"] and not report["missing"]
    print(json.dumps({"cancellation": cancellation()}))
