from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from datetime import timedelta
from threading import Event

import pytest

from examples.history_recovery import NOW, SCOPE, reviewed_example
from remediator import casebook, dependency_recovery as dr
from remediator.history_recovery import Incident
from remediator.recovery_example import example, sql_sum, verify_sum
from remediator.recovery_flow import Correction, Work, impact, recover


def states(args, **kwargs):
    return [r["state"] for r in recover(**args, execute=True, limit=20, **kwargs)["work"]]


def test_resume(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    assert recover(**args)["work"][0]["state"] == "planned"
    assert not list(tmp_path.iterdir())
    assert recover(**args, execute=True)["work"][1]["reason"] == "limit"
    assert states(args) == ["complete", "done"]
    assert states(args) == ["complete", "complete"]
    assert (tmp_path / "daily").read_bytes() == b"9"
    (tmp_path / "raw").write_bytes(b"wrong")
    assert states(args) == ["held", "held"]


@pytest.mark.parametrize("change", [dict(authorized=False), dict(stopped=True), dict(paused=True),
                                   dict(writer_closed=False), dict(remaining=0), dict(deadline=NOW),
                                   dict(version="v2"), dict(owner="ledger"), dict(publication="staging")])
def test_revocation_before_publish(tmp_path, change):
    args = example(tmp_path.resolve(), NOW)
    w = args["schedule"][0]
    probe = args["probe"]
    overrides = {}

    def transform(inputs):
        overrides.update(change)
        return w.transform(inputs)

    args["probe"] = lambda job: replace(probe(job), **overrides)
    args["schedule"][0] = replace(w, transform=transform)
    assert states(args) == ["held", "held"]
    overrides.clear()
    assert "claim" in recover(**args, execute=True)["work"][0]["reason"]
    assert not w.file.path.exists()


def test_interrupt_and_concurrency(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    w = args["schedule"][0]
    entered, release = Event(), Event()
    calls = []

    def transform(inputs):
        calls.append(True)
        entered.set()
        assert release.wait(5)
        raise KeyboardInterrupt

    args["schedule"][0] = replace(w, transform=transform)
    with ThreadPoolExecutor() as pool:
        run = pool.submit(states, args)
        assert entered.wait(5)
        assert states(args) == ["held", "held"]
        release.set()
        with pytest.raises(KeyboardInterrupt):
            run.result()
    assert states(args) == ["held", "held"]
    assert calls == [True]


def test_empty_and_conflict(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    probe = args["probe"]
    args["probe"] = lambda w: replace(probe(w), publication="empty")
    assert states(args) == ["empty", "empty"]
    args["probe"] = probe
    w = args["schedule"][0]
    event = dict(job=w.key[0], partition=w.key[1], version="v1", state="failed",
                 at=int(NOW.timestamp()), attempt=1)
    args["observations"] = [event, dict(event, state="success")]
    assert states(args) == ["held", "held"]
    args["observations"] = [event]
    assert states(args) == ["held", "held"]


def test_delivery_then_blocked_sql(tmp_path):
    root = tmp_path.resolve()
    args = example(root, NOW + timedelta(days=2))
    args["clock"] = lambda: NOW
    book = args["book"] = root / "cases"
    reviewed_example(root, book)
    original = book.read_bytes()
    day = NOW.date().isoformat()
    src, daily = args["schedule"]
    close = NOW - timedelta(minutes=5)
    file = lambda name: dr.File(root / name, "v2", close.timestamp())
    src = replace(src, close=close, file=file("raw"), route="input")
    data = src.transform({})
    dr.publish(src.key, src.file, data, clock=NOW.timestamp)
    item = Incident(SCOPE, day, "v2", "source_missing", "empty", NOW - timedelta(minutes=2),
                    NOW + timedelta(minutes=5))
    totals = Work(("totals", day), file("totals"), close, (src.key,), "history",
                  sql_sum, verify_sum, incident=item)
    daily = replace(daily, close=close, file=file("final"), requires=(totals.key,))
    args["schedule"] = [daily, totals, src]
    probe = args["probe"]
    signal = dict(job=SCOPE.job, env=SCOPE.env, target=SCOPE.target, schema=SCOPE.schema,
                  input_ref=item.input_ref, producer=SCOPE.producer, observed_at=NOW.isoformat(),
                  deadline=item.deadline.isoformat(), run="succeeded", complete=True,
                  sha256=dr._digest(data))

    def live(w):
        return replace(probe(w), owner="blocked" if w == daily else "local_failure",
                       attempt=1, incident=item, signal=signal, due=close)

    args["probe"] = live
    event = dict(partition=day, version="v2", at=int(item.failed_at.timestamp()), attempt=1)
    args["observations"] = [dict(event, job="export", state="success"),
                            dict(event, job="totals", state="failed", kind="local", code=item.error_code),
                            dict(event, job="daily", state="upstream_failed")]
    assert states(args, use_history=False) == ["complete", "held", "held"]
    result = recover(**args, execute=True, limit=2)
    assert result["trace"]["groups"][0]["affected"][0]["work"]["job"] == "daily"
    assert result["work"][1]["cases"] == ("first",)
    assert result["work"][-1]["state"] == "done", str(result["work"])
    assert daily.file.path.read_bytes() == b"9"
    assert states(args) == ["complete"] * 3
    assert book.read_bytes() == original


def test_429(tmp_path):
    args = example(tmp_path.resolve(), NOW + timedelta(days=2))
    args["clock"] = lambda: NOW
    root = tmp_path.resolve()
    book = args["book"] = root / "cases"
    w = args["schedule"][0]
    scope = replace(SCOPE, job=w.key[0])
    failed = NOW - timedelta(minutes=2)
    item = Incident(scope, w.key[1], "v1", "http_rate_limited", "empty", failed,
                    NOW + timedelta(minutes=5))
    ids = dict(case_id="prior", input_ref="2026-01-01:v0")
    yesterday = NOW - timedelta(days=1)
    casebook._append(book, dict(type="case", **ids, **asdict(scope), error_code=item.error_code,
                                write_state="empty", input_size=9, occurred_at=yesterday.isoformat(),
                                action="wait_for_service"))
    casebook._append(book, dict(type="confirm", **ids, reviewed=True, applied=True,
                                same_input_result="resolved", confirmed_at=yesterday.isoformat()))
    args["schedule"] = [replace(w, file=replace(w.file, since=failed.timestamp()), close=failed,
                                route="history", incident=item)]
    args["observations"] = [dict(job=w.key[0], partition=w.key[1], version="v1",
                                 at=int(failed.timestamp()), state="failed", kind="local",
                                 attempt=1, code=item.error_code)]
    probe = args["probe"]
    due = NOW + timedelta(seconds=1)
    args["probe"] = lambda job: replace(probe(job), due=due, attempt=1, owner="local_failure",
                                        incident=item, input_size=10)
    assert states(args) == ["held"]
    due = NOW
    valid = book.read_text()
    book.write_text(valid.replace('"resolved"', '"unresolved"'))
    assert states(args) == ["held"]
    book.write_text(valid)
    assert states(args) == ["done"]
    assert states(args) == ["complete"]


def test_hour_to_month(tmp_path):
    day = "2026-01-02"
    hours = {day: [day + f"T{i:02d}:00+00:00" for i in range(24)]}
    spec = dict(timezone="UTC", day_start="00:00", available_from="2026-01-01",
                as_of="2026-01-31", jobs={
                    "raw": dict(grain="day", depends_on={}),
                    "rolling": dict(grain="day", depends_on={"raw": {"rolling": 2}}),
                    "monthly": dict(grain="month", depends_on={"raw": "month"})})
    edges = impact(spec, "raw", [hours[day][2]], hours)
    assert len(edges) == 4
    now = NOW + timedelta(days=31)
    root = tmp_path.resolve()
    args = example(root, now)
    schedule = args["schedule"] = []
    for key in sorted(set(edges).union(*edges.values())):
        file = dr.File(root / "_".join(key), "new", NOW.timestamp())
        if key in edges:
            schedule.append(Work(key, file, now, edges[key], "derive", sql_sum, verify_sum))
        elif key[1] == hours[day][2]:
            schedule.append(Work(key, file, now, (), "backfill", lambda _: b"3",
                                 lambda _, data: data == b"3"))
        else:
            dr.publish(key, file, b"1", clock=NOW.timestamp)
            schedule.append(Work(key, file, now))
    args["correction"] = Correction(spec, "raw", (hours[day][2],), hours)
    schedule.append(Work(("unrelated", day), dr.File(root / "unused", "new", NOW.timestamp()),
                         now, (), "backfill", lambda _: b"ignored", lambda *_: True))
    assert states(args).count("done") == 5
    assert not (root / "unused").exists()
    assert (root / "monthly_2026-01").read_bytes() == b"56"
    assert (root / "rolling_2026-01-03").read_bytes() == b"27"
    assert set(states(args)) == {"complete"}


def test_post_publish_uncertainty_stays_fenced(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    probe = args["probe"]

    def lag(w):
        check = probe(w)
        return replace(check, publication="uncertain") if w.file.marker.exists() else check

    args["probe"] = lag
    assert states(args) == ["held", "held"]
    assert (tmp_path / "raw").exists()
    args["probe"] = probe
    assert states(args) == ["held", "held"]


def test_late_scan_and_zero_rows(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    w = args["schedule"][0]
    args["schedule"][0] = replace(w, transform=lambda _: b"\n", verify=lambda _, d: d == b"\n")
    assert not recover(**args, grace=timedelta(days=2))["work"][0]["gap"]
    assert states(args) == ["done", "done"]
    assert (tmp_path / "daily").read_bytes() == b"0"


def test_midway_failure_blocks_only_dependents(tmp_path):
    args = example(tmp_path.resolve(), NOW)
    a, b = args["schedule"]
    sibling = replace(b, key=("other", b.key[1]), file=replace(b.file, path=b.file.path.with_name("other")))
    child = replace(b, key=("child", b.key[1]), file=replace(b.file, path=b.file.path.with_name("child")),
                    requires=(b.key,))
    args["schedule"] = [a, replace(b, verify=lambda *_: False), sibling, child]
    result = recover(**args, execute=True, limit=4)
    assert {r["job"]: r["state"] for r in result["work"]} == {
        "export": "done", "daily": "held", "other": "done", "child": "held"}
    assert not child.file.path.exists() and sibling.file.path.read_bytes() == b"9"


def test_read_only_cli(tmp_path, monkeypatch, capsys):
    import json
    from remediator.recovery_flow import main

    root = tmp_path.resolve()
    manifest = root / "inventory.json"
    manifest.write_text(json.dumps(dict(as_of=NOW.isoformat(), journal=str(root / "db"),
                                        observations=[], schedule=[dict(
                                            job="raw", partition="2026-01-01", version="v1",
                                            path=str(root / "raw"), since=NOW.timestamp(),
                                            close=NOW.isoformat(), publication="absent")])))
    monkeypatch.setattr("sys.argv", ["recovery_flow", str(manifest)])
    main()
    assert json.loads(capsys.readouterr().out)["work"][0]["gap"]
    assert list(root.iterdir()) == [manifest]
