"""Replay 30 synthetic daily incidents. Run from the checkout with python -m examples.casebook_month."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile

from remediator import casebook, rules

JOBS = (
    ("collect", "source_missing", "wait_for_delivery"),
    ("transform", "data_format", "restore_mapping"),
    ("load", "network_transient", "wait_for_service"),
)


def audit(expected, rows):
    """Compare the full multiset, including values, against today's source manifest."""
    actual = Counter(rows)
    wanted = Counter(expected)
    return {"duplicates": sum(n - 1 for n in Counter(k for k, _ in rows).values()),
            "missing": sum((wanted - actual).values()), "extra": sum((actual - wanted).values())}


def exercise(folder, day, query):
    """Independent synthetic operator path. Never receives a recommendation."""
    manifest = [(day * 1000 + i, 2 * (day + i)) for i in range(query["input_size"])]
    path = folder / f"{day}.csv"
    stage = query["stage"]
    partial = query["write_state"] == "partial"
    changed = query["schema"] == "v2"
    if stage == "collect":
        assert not path.exists()
    # Model a delayed delivery, or a missing export with identical visible symptoms.
    path.write_text(("key,cents" if changed else "key,value") + "\n" +
                    "".join(f"{key},{day + i}\n" for i, (key, _) in enumerate(manifest)))
    header, *lines = path.read_text().splitlines()
    # A stale mapping expects a missing column. The operator restores the v1
    # mapping on ordinary days and adapts to a renamed column on day 14.
    if stage == "transform":
        stale_column = "value" if changed else "amount"
        assert stale_column not in header.split(",")
    column = "cents" if changed else "value"
    position = header.split(",").index(column)
    rows = [(int(parts[0]), int(parts[position]) * 2) for parts in
            (line.split(",") for line in lines)]
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE sales (id INTEGER, amount INTEGER)")
        if partial:
            db.executemany("INSERT INTO sales VALUES (?, ?)", rows[:2])
        existing = db.execute("SELECT * FROM sales").fetchall()
        before = audit(manifest, existing)
        db.execute("SAVEPOINT comparison")
        db.executemany("INSERT INTO sales VALUES (?, ?)", rows)
        blind = audit(manifest, db.execute("SELECT * FROM sales").fetchall())
        db.execute("ROLLBACK TO comparison")
        db.executemany("INSERT INTO sales VALUES (?, ?)", rows[len(existing):])
        after = audit(manifest, db.execute("SELECT * FROM sales").fetchall())
    action = JOBS[(day - 1) % 3][2]
    if partial:
        action = "reconcile_load"
    elif changed:
        action = "adapt_schema" if stage == "transform" else "restore_source"
    elif day == 25:
        action = "restore_source"
    return action, before, blind, after


def replay(folder):
    seed = json.loads((Path(__file__).resolve().parents[1] / "tests/fixtures/rules.json").read_text())
    book = folder / "history.jsonl"
    book.touch(exist_ok=False)
    scores = {name: Counter(correct=0, wrong=0, hold=0) for name in ("rules", "history")}
    checks = Counter()
    days = []
    for day in range(1, 31):
        now = datetime(2026, 1, day, tzinfo=timezone.utc)
        stage, code, _ = JOBS[(day - 1) % 3]
        query = dict(job=f"sales_{stage}", error_code=code, env="demo", target="sales",
                     job_version="b" if day == 20 else "a", stage=stage,
                     schema="v2" if day in (13, 14) else "v1",
                     write_state="partial" if day in (15, 24) else "empty",
                     input_size=80 if day == 19 else 8)
        cases, problems = casebook.load(book)
        if problems:
            raise ValueError(problems)
        advice = casebook.advise(cases, as_of=now, **query)
        rule = rules.choose(code, seed["retryable"][code],
                            [r for r in seed["rules"] if r["error_code"] == code],
                            {"env": {}, "conf": {}}, None, lambda *_: None)["action"]
        picks = {"rules": None if rule == rules.ESCALATE else rule, "history": advice["action"]}

        # Only now reveal the simulated review and compute the day's local output.
        action, before, blind, after = exercise(folder, day, query)
        checks.update(after)
        if query["write_state"] == "partial":
            checks["partial_missing"] += before["missing"]
            checks["blind_append_duplicates"] += blind["duplicates"]
        for name, pick in picks.items():
            # Give retry credit on a transient outage that clears before another attempt.
            correct = pick == action or (pick == rules.RETRY and action == "wait_for_service")
            scores[name]["hold" if not pick else "correct" if correct else "wrong"] += 1
        days.append(dict(day=day, **picks, reason=advice["reason"], operator=action, audit=after))
        identity = dict(case_id=f"d{day}", input_ref=now.date().isoformat())
        result = "unresolved" if any(after.values()) else "resolved"
        with book.open("a") as stream:
            print(json.dumps(dict(type="case", **query, **identity, action=action,
                                  occurred_at=now.isoformat())), file=stream)
            print(json.dumps(dict(type="confirm", **identity, reviewed=True, applied=True,
                                  confirmed_at=(now + timedelta(hours=1)).isoformat(),
                                  same_input_result=result)), file=stream)
    for counts in scores.values():
        counts["suggestions"] = counts["correct"] + counts["wrong"]
    return dict(candidates=len(days), scores=scores, local_checks=checks, days=days)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(replay(Path(directory)), indent=2))
