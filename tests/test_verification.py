"""Exercise the wrapper, SQL ledger and policy with a local Iceberg table."""

import itertools
import json
import os
import sys
from types import SimpleNamespace

import pytest

from remediator import config, core, ledger, spark_submit
from remediator import verification as v
from remediator.jobtypes import tasklog
from tests.fakeairflow import DAG, RUN, TASK

needs_db = pytest.mark.skipif(not os.getenv("REMEDIATOR_TEST_DSN"), reason="needs Postgres")
ROWS = [{"id": 1}, {"id": 2}]


def test_multiset():
    assert v.digest(ROWS) == v.digest(reversed(ROWS))
    assert v.digest(ROWS) != v.digest(ROWS[:1] * 2)
    assert v.digest(ROWS) != v.digest([{"id": True}, {"id": 2}])


@pytest.fixture
def job(db, tmp_path, monkeypatch):
    pa = pytest.importorskip("pyarrow")
    load = pytest.importorskip("pyiceberg.catalog").load_catalog
    props = {"type": "sql", "uri": f"sqlite:///{tmp_path}/db", "warehouse": f"file://{tmp_path}/wh"}
    for key, val in props.items():
        monkeypatch.setenv("PYICEBERG_CATALOG__CHECKS__" + key.upper(), val)
    cat = load("checks", **props)
    cat.create_namespace("sales")
    table = cat.create_table("sales.export", schema=pa.schema([("id", pa.int64())]))
    target = "checks.sales.export"
    monkeypatch.setattr(config, "AIRFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "airflow_log")
    monkeypatch.setattr(config, "SCHEDULER", "airflow:test")
    monkeypatch.setenv("REMEDIATOR_FINAL_RECEIPTS", str(tmp_path))
    monkeypatch.setenv("REMEDIATOR_ACTIVE_VERIFY_S", "15")
    ledger.sync_outputs(
        db["conn"],
        [
            {
                "scheduler": config.SCHEDULER,
                "workflow_id": DAG,
                "task_id": TASK,
                "external_writes": "none",
                "outputs": [dict(v.SCOPE, identifier=target)],
            }
        ],
    )
    spec = {
        "run_key": RUN,
        "version": "input-v2",
        "target": target,
        "table_uuid": str(table.metadata.table_uuid),
        "expected": v.digest(ROWS),
        # A cold reader process alone takes about 4 s on an idle machine (it imports
        # PyIceberg and PyArrow), so the window a test gives it must be far longer. The
        # reads that wait out the whole window are cut short by the cap below.
        "seconds": 60,
        "exclusive_final_append": True,
    }
    driver = tmp_path / "driver.py"
    driver.write_text("""
import os, sys, json
from pyiceberg.catalog import load_catalog
import pyarrow as pa
print('local-1234567890123')
table=load_catalog("checks").load_table("sales.export")
rows=json.loads(sys.argv[1])
if rows:
    table.append(pa.Table.from_pylist(rows),snapshot_properties={
      "jr-request":os.environ.get("JR_REQUEST","plain"),"jr-input":sys.argv[2],"spark.app.id":"local-1234567890123"})
else:
    print("JR_EMPTY",os.environ.get("JR_REQUEST","plain"),sys.argv[2])
if int(sys.argv[3]):
    print("java.net.SocketException: Connection reset")
sys.exit(int(sys.argv[3]))
""")

    def submit(rows, rc=0, attempt=1, version="input-v2", ordinary=False, expected=None):
        lines = []
        run = core.RunIdentity(
            "orders",
            RUN,
            attempt,
            scheduler=config.SCHEDULER,
            workflow_id=DAG,
            task_id=TASK,
        )
        res = spark_submit.submit(
            "orders",
            [str(driver), json.dumps(rows), version, str(rc)],
            run=run,
            spark_submit=sys.executable,
            emit=lines.append,
            **({"expected_rows": expected} if ordinary else {"verification": spec}),
        )
        if not res.ok:
            path = tmp_path / tasklog.unit_name(run)
            path.parent.mkdir(parents=True, exist_ok=True)
            records = [{"event": line, "level": "info"} for line in lines]
            records.append(
                {
                    "event": "Task failed with exception",
                    "level": "error",
                    "logger": "task",
                    "error_detail": [{"exc_type": "RuntimeError", "exc_value": "rc=1"}],
                }
            )
            path.write_text(
                "\n".join(json.dumps(dict(r, timestamp="2026-01-01T10:00:00Z")) for r in records)
            )
        return run, res

    return submit, spec, table


@needs_db
@pytest.mark.parametrize(
    "rows,rc,version,expected,result",
    [
        (ROWS, 0, "input-v2", ROWS, "verified"),
        (ROWS, 1, "input-v2", ROWS, "original confirmed"),
        ([], 0, "input-v2", ROWS, "missing output"),
        ([], 0, "input-v2", [], "verified"),
        (ROWS[:1], 0, "input-v2", ROWS, "output multiset mismatch"),
        (ROWS[:1] * 2, 0, "input-v2", ROWS, "output multiset mismatch"),
        (ROWS, 0, "old", ROWS, "writer or input unverified"),
        ([], 1, "input-v2", ROWS, "pristine"),
    ],
)
def test_wrapper(db, job, rows, rc, version, expected, result):
    submit, spec, _ = job
    spec["expected"] = v.digest(expected)
    run, res = submit(rows, rc, version=version)
    state, proof = db["q"]("SELECT state, verification FROM attempt")[0]
    assert proof.get("outcome", proof["result"]) == result
    assert res.ok == (result in ("original confirmed", "verified"))
    assert state == ("COMPLETED" if res.ok else "FAILED")
    if not res.ok:
        decision = core.judge(run)
        assert not decision.retry and "output" in decision.reason
        assert db["q"]("SELECT count(*) FROM notification")[0][0]


@needs_db
@pytest.mark.parametrize("conflict", [False, True])
def test_fenced_retry(db, job, airflow, tmp_path, monkeypatch, conflict):
    sdk = pytest.importorskip("airflow.sdk")
    from remediator.adapters.airflow import Remediate, before_retry

    submit, spec, _ = job
    # Simulated independent admission controller. Real driver has no receipt write access.
    original = v.Reader.read

    def reject(self, proof, **kwargs):
        if not kwargs.get("wait"):
            return original(self, proof, **kwargs)
        monkeypatch.setattr(v.Reader, "read", original)
        path = tmp_path / (proof["request"] + ".json")
        if not path.exists():
            path.write_text(
                json.dumps(
                    {
                        "request": proof["request"],
                        "contract": spec,
                        "state": "terminal_absent_fenced_exclusive",
                    }
                )
            )
        return original(self, proof, **kwargs)

    monkeypatch.setattr(v.Reader, "read", reject)
    _run, res = submit([], 1)
    assert not res.ok
    ti = SimpleNamespace(dag_id=DAG, task_id=TASK, run_id=RUN, try_number=1, map_index=-1)
    ctx = {"ti": ti, "run_id": RUN}
    policy = Remediate("orders", mode="sync")
    out = policy.evaluate(RuntimeError(), 1, 2, ctx)
    assert out.action == sdk.RetryAction.RETRY, out.reason
    assert db["q"]("SELECT error_code FROM failures") == [("connection_lost",)]
    ti.try_number = airflow.try_number = 2
    airflow.state = "running"
    if conflict:
        import pyarrow as pa
        from airflow.sdk.exceptions import AirflowFailException

        job[2].append(pa.Table.from_pylist(ROWS))
        with pytest.raises(AirflowFailException, match="fence unavailable"):
            before_retry(ctx, task_log=True)
        return
    before_retry(ctx, task_log=True)
    with pytest.raises(v.ContractRequired):
        core.overrides_for(
            core.RunIdentity(
                "orders", RUN, 2, scheduler=config.SCHEDULER, workflow_id=DAG, task_id=TASK
            )
        )
    assert submit(ROWS, attempt=2)[1].ok
    assert db["q"]("SELECT verification->>'outcome' FROM attempt WHERE try_number=2") == [
        ("retry verified",)
    ]
    assert db["q"]("SELECT output_check FROM outcome") == [("passed",)]


@needs_db
@pytest.mark.parametrize("same_request,delay,budget", [(True, 1, 8), (False, 1, 8), (True, 20, 25)])
def test_delayed_append(job, monkeypatch, same_request, delay, budget):
    import threading

    import pyarrow as pa

    submit, spec, table = job
    spec["seconds"] = budget
    monkeypatch.delenv("REMEDIATOR_ACTIVE_VERIFY_S")        # the window itself is tested
    original = v.Reader.read

    def delayed(self, proof, wait=False, **kwargs):
        if not wait:
            return original(self, proof, **kwargs)
        summary = {
            "jr-request": proof["request"] if same_request else "another-request",
            "jr-input": spec["version"],
            "spark.app.id": "local-1234567890123",
        }
        timer = threading.Timer(
            delay, lambda: table.append(pa.Table.from_pylist(ROWS), snapshot_properties=summary)
        )
        timer.start()
        try:
            return original(self, proof, wait=True)
        finally:
            timer.join()

    monkeypatch.setattr(v.Reader, "read", delayed)
    assert submit([], 1)[1].ok is same_request
    assert len(table.metadata.snapshots) == 1


@needs_db
@pytest.mark.parametrize("field,value", [("run_key", "earlier"), ("exclusive_final_append", False)])
def test_invalid_contract_never_launches(job, field, value):
    submit, spec, _ = job
    spec[field] = value
    run, res = submit(ROWS)
    assert not res.command and not res.ok
    assert not core.judge(run).retry


@needs_db
@pytest.mark.parametrize("direct,seconds", [(True, 15), (True, 25), (True, 45), (False, 5)])
def test_verified_prewrite_oom_keeps_adjustment(job, tmp_path, monkeypatch, direct, seconds):
    job[1]["seconds"] = seconds
    from remediator.jobtypes.spark import collector

    if direct:
        monkeypatch.setenv("REMEDIATOR_HISTORY_URL", "mock")
        monkeypatch.setattr(
            collector,
            "history",
            lambda path: (
                {"id": "local-1234567890123", "attempts": [{"completed": True}]}
                if path == "applications/local-1234567890123"
                else []
            ),
        )
    from tests.fakespark import BROADCAST

    monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
    run, res = job[0]([], 1)
    assert not res.ok
    path = tmp_path / tasklog.unit_name(run)
    records = [json.loads(line) for line in path.read_text().splitlines()]
    for r in records:
        if r["event"].startswith("spark| java.net.SocketException"):
            r["event"] = "spark| " + BROADCAST
    if not direct:
        records.insert(
            -1,
            dict(
                records[0],
                event='spark-submit orders: writes {"state":"none","code":"no_write_query"}',
            ),
        )
    path.write_text("\n".join(json.dumps(r) for r in records))
    decision = core.judge(run)
    assert decision.retry is direct
    if direct:
        assert "driver.memory" in decision.applied, decision.reason


@needs_db
def test_unreadable_after_exit_never_verifies(db, job, monkeypatch):
    probe = v.Reader.read
    monkeypatch.setattr(
        v.Reader,
        "read",
        lambda self, proof, wait=False, **kw: (
            "verification unavailable" if wait else probe(self, proof, **kw)
        ),
    )
    run, res = job[0](ROWS)
    assert not res.ok and not core.judge(run).retry
    assert db["q"]("SELECT state FROM attempt") == [("FAILED",)]


def test_observation_window_and_load(monkeypatch):
    clock = [0.0]
    reads = []
    monkeypatch.setattr(
        v,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock[0], sleep=lambda s: clock.__setitem__(0, clock[0] + s)
        ),
    )
    monkeypatch.setattr(v, "inspect_table", lambda proof: reads.append(clock[0]) or "pristine")
    monkeypatch.delenv("REMEDIATOR_FINAL_RECEIPTS", raising=False)
    for seconds in (2, 15, 25, 120):
        clock[0] = 0
        reads.clear()
        data = {"contract": {"seconds": seconds}, "rc": 1}
        assert v.observe(data, True, seconds) == "pristine"
        assert len(reads) <= v.MAX_READS
        assert all(b - a >= 0.249 for a, b in itertools.pairwise(reads))
        assert seconds - 1.25 <= reads[-1] < seconds


@needs_db
@pytest.mark.parametrize("valid", [True, False])
def test_receipt_during_poll(job, db, monkeypatch, tmp_path, valid):
    import threading
    import time

    original = v.Reader.read
    elapsed = []

    def issue(self, proof, **kwargs):
        if not kwargs.get("wait"):
            return original(self, proof, **kwargs)
        path = tmp_path / (proof["request"] + ".json")
        contract = dict(proof["contract"])
        if not valid:
            contract["version"] += "-other"
        receipt = {
            "request": proof["request"],
            "contract": contract,
            "state": "terminal_absent_fenced_exclusive",
        }
        pending = tmp_path / "pending"
        pending.write_text(json.dumps(receipt))
        timer = threading.Timer(0.4, pending.rename, args=(path,))
        start = time.monotonic()
        timer.start()
        try:
            return original(self, proof, **kwargs)
        finally:
            timer.join()
            elapsed.append(time.monotonic() - start)

    monkeypatch.setattr(v.Reader, "read", issue)
    run, result = job[0]([], 1)
    assert not result.ok
    proof = db["q"]("SELECT verification FROM attempt")[0][0]
    assert bool(proof.get("authority")) is valid
    assert (elapsed[0] < 3) is valid
    assert core.judge(run).retry is valid
    assert not job[2].refresh().metadata.snapshots


@needs_db
def test_post_deadline_comparison_does_not_recover(job, db):
    import pyarrow as pa

    submit, spec, table = job
    run, res = submit([], 1)
    assert not res.ok and not core.judge(run).retry
    proof = db["q"]("SELECT verification FROM attempt")[0][0]
    table.append(
        pa.Table.from_pylist(ROWS),
        snapshot_properties={
            "jr-request": proof["request"],
            "jr-input": spec["version"],
            "spark.app.id": proof["app"],
        },
    )
    report = v.reconcile(db["q"]("SELECT attempt_id FROM attempt")[0][0])
    assert report["observed"] == "complete" and report["read_only"]
    assert report["recorded"] == "pristine"
    assert db["q"]("SELECT state, verification->>'result' FROM attempt") == [("FAILED", "pristine")]
    assert len(table.refresh().metadata.snapshots) == 1


def test_stalled_verifier_killed(monkeypatch):
    import subprocess
    import time

    launch = subprocess.Popen
    children = []

    def stalled(args, **kwargs):
        child = launch([sys.executable, "-c", "import time; time.sleep(30)"], **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(v.subprocess, "Popen", stalled)
    start = time.monotonic()
    assert v.probe({"contract": {"seconds": 2}}) == v.UNAVAILABLE
    assert time.monotonic() - start < 2.25
    assert children[0].poll() is not None


@needs_db
def test_external_write_overrides_exact_result(job, db, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_HISTORY_URL", "mock")
    monkeypatch.setattr(
        spark_submit, "_history", lambda *args: {"sql_writes": [["iceberg_table", "x.y.z"]]}
    )
    run, result = job[0](ROWS)
    assert not result.ok and not core.judge(run).retry
    assert db["q"]("SELECT verification->>'result' FROM attempt") == [("undeclared Spark write",)]
    assert len(job[2].refresh().metadata.snapshots) == 1


@pytest.mark.parametrize("field", ["request", "version", "table_uuid", "exclusive_final_append"])
def test_exact_receipt_identity(tmp_path, monkeypatch, field):
    monkeypatch.setenv("REMEDIATOR_FINAL_RECEIPTS", str(tmp_path))
    proof = {
        "request": "a" * 32,
        "contract": {
            "version": "v1",
            "table_uuid": "t",
            "exclusive_final_append": True,
        },
    }
    receipt = json.loads(json.dumps(proof))
    receipt["state"] = "terminal_absent_fenced_exclusive"
    if field == "request":
        receipt[field] = "b" * 32
    else:
        receipt["contract"][field] = 1 if field == "exclusive_final_append" else "other"
    (tmp_path / (proof["request"] + ".json")).write_text(json.dumps(receipt))
    assert not v.receipt_matches(proof)


def test_receipt_rejects_duplicate_fields_and_links(tmp_path, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_FINAL_RECEIPTS", str(tmp_path))
    proof = {"request": "a" * 32, "contract": {"version": "v1"}}
    payload = json.dumps({**proof, "state": "terminal_absent_fenced_exclusive"})
    path = tmp_path / (proof["request"] + ".json")
    path.write_text('{"request":"old",' + payload[1:])
    assert not v.receipt_matches(proof)
    path.rename(tmp_path / "other")
    (tmp_path / "other").write_text(payload)
    path.symlink_to(tmp_path / "other")
    assert not v.receipt_matches(proof)


@needs_db
@pytest.mark.parametrize("fault", ["lost", "ack", "late", "changed", "paused", "unknown",
                                   "changed_log", "changed_before_retry"])
def test_atomic_adapter(db, job, airflow, tmp_path, monkeypatch, fault):
    import psycopg2

    sdk = pytest.importorskip("airflow.sdk")
    from airflow.sdk.exceptions import AirflowFailException

    from remediator import atomic_batch as batch
    from remediator.adapters.airflow import Remediate, before_retry

    submit, spec, _ = job
    spec.pop("table_uuid")
    spec.update(target=batch.TARGET, business_key="daily/orders")
    ledger.sync_outputs(
        db["conn"],
        [
            {
                "scheduler": config.SCHEDULER,
                "workflow_id": DAG,
                "task_id": TASK,
                "external_writes": "none",
                "outputs": [batch.SCOPE],
            }
        ],
    )
    (tmp_path / "driver.py").write_text("""
import os,sys,pathlib
print("local-1234567890123")
pathlib.Path(os.environ["JR_RESULT_FILE"]).write_text(sys.argv[1])
""")
    monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
    if fault != "unknown":
        from remediator.jobtypes.spark import collector

        monkeypatch.setenv("REMEDIATOR_HISTORY_URL", "mock")
        monkeypatch.setattr(
            collector,
            "history",
            lambda path: (
                {"id": "local-1234567890123", "attempts": [{"completed": True}]}
                if path == "applications/local-1234567890123"
                else []
            ),
        )
    original = batch.publish

    def disconnect(proof, records):
        monkeypatch.setattr(batch, "publish", original)
        if fault == "ack":
            original(proof, records)
        raise psycopg2.OperationalError("lost connection")

    monkeypatch.setattr(batch, "publish", disconnect)
    _run, result = submit(ROWS)
    assert result.ok == (fault == "ack")
    proof = db["q"]("SELECT verification FROM attempt")[0][0]
    def change_history():
        path = tmp_path / tasklog.unit_name(_run)
        assert "no_write_query" in path.read_text()
        path.write_text(path.read_text().replace("no_write_query", "write_stage_not_started"))

    if fault == "changed_log":
        change_history()
    if fault in ("unknown", "changed_log"):
        assert not core.judge(_run).retry
        return
    if fault == "ack":
        assert batch.read(proof) == "complete"
        return
    ti = SimpleNamespace(dag_id=DAG, task_id=TASK, run_id=RUN, try_number=1, map_index=-1)
    ctx = {"ti": ti, "run_id": RUN}
    policy = Remediate("orders", mode="sync")
    out = policy.evaluate(RuntimeError(), 1, 2, ctx)
    assert out.action == sdk.RetryAction.RETRY, out.reason
    ti.try_number = airflow.try_number = 2
    airflow.state = "running"
    if fault in ("late", "paused", "changed_before_retry"):
        if fault == "changed_before_retry":
            change_history()
        elif fault == "late":
            original(proof, ROWS)
        else:
            from remediator import governor

            monkeypatch.setattr(
                governor, "check", lambda *a, **kw: SimpleNamespace(reason="paused")
            )
        with pytest.raises(AirflowFailException):
            before_retry(ctx, task_log=True)
        return
    before_retry(ctx, task_log=True)
    if fault == "changed":
        spec["version"] = "next"
    assert submit(ROWS, attempt=2)[1].ok == (fault == "lost")
    assert db["q"]("SELECT records FROM jr_atomic_batch") == ([(ROWS,)] if fault == "lost" else [])


@needs_db
@pytest.mark.parametrize(
    "rows,count,result",
    [
        (ROWS, None, "complete"),
        ([], None, "output intent unverified"),
        ([], 0, "complete"),
        ([], 2, "missing output"),
        (ROWS, 0, "row count mismatch"),
    ],
)
def test_default_append(db, job, rows, count, result):
    run, res = job[0](rows, ordinary=True, expected=count)
    assert res.ok == (result == "complete")
    assert db["q"]("SELECT verification->>'result' FROM attempt") == [(result,)]
    if not res.ok:
        assert not core.judge(run).retry
        with pytest.raises(v.ContractRequired):
            core.record_attempt(run, {}, True)


@needs_db
def test_ordinary_read_only(db, job):
    ledger.sync_outputs(db["conn"], [])
    assert job[0]([], ordinary=True)[1].ok


@needs_db
def test_atomic_race_and_restart(db):
    import subprocess

    from psycopg2.extensions import make_dsn

    env = dict(
        os.environ,
        REMEDIATOR_DB_DSN=make_dsn(
            os.environ["REMEDIATOR_TEST_DSN"], options="-c search_path=" + db["schema"]
        ),
    )

    def start(version, request):
        return subprocess.Popen(
            [sys.executable, "-m", "examples.atomic_load", "orders", version, request],
            env=env,
            stdout=subprocess.PIPE,
            text=True,
        )

    def result(proc):
        stdout, _ = proc.communicate(timeout=15)
        assert proc.returncode == 0
        return stdout.strip()

    writers = [start("one", str(i)) for i in range(6)]
    results = [result(proc) for proc in writers]
    assert results.count("complete") == 1
    assert results.count("equivalent batch") == 5
    owner = str(results.index("complete"))
    assert result(start("one", owner)) == "complete"
    assert result(start("two", "different")) == "conflict"
    assert db["q"](
        "SELECT input_version,request_id,jsonb_array_length(records) FROM jr_atomic_batch"
    ) == [("one", owner, 2)]


@needs_db
def test_missing_unique_constraint_blocks_batch(db):
    from remediator import atomic_batch as batch

    db["q"]("ALTER TABLE jr_atomic_batch DROP CONSTRAINT jr_atomic_batch_pkey; "
            "ALTER TABLE jr_atomic_batch ADD CONSTRAINT redundant UNIQUE(request_id); SELECT 1")
    assert (
        batch.read({"request": "abc", "contract": {"business_key": "key"}})
        == "batch constraints unavailable"
    )


@needs_db
@pytest.mark.skipif(os.getenv("JR_LONG_TESTS") != "1", reason="opt-in wall clock experiment")
@pytest.mark.parametrize(
    "seconds,event", [(15, "late"), (25, "receipt"), (45, "absent"), (45, "wrong"), (45, "late"),
                      (45, "receipt"), (45, "capped")]
)
def test_live_window(db, job, tmp_path, monkeypatch, seconds, event):
    import threading
    import time

    import pyarrow as pa

    monkeypatch.delenv("REMEDIATOR_ACTIVE_VERIFY_S", raising=False)
    if event == "capped":
        monkeypatch.setenv("REMEDIATOR_ACTIVE_VERIFY_S", "25")
    delay = 30 if seconds == 45 else 20
    submit, spec, table = job
    spec["seconds"] = seconds
    readers = []
    original = v.Reader.read

    def observe(self, proof, **kwargs):
        if kwargs.get("wait") and not readers:

            def deliver():
                if event in ("late", "capped"):
                    table.append(
                        pa.Table.from_pylist(ROWS),
                        snapshot_properties={
                            "jr-request": proof["request"],
                            "jr-input": spec["version"],
                            "spark.app.id": proof["app"],
                        },
                    )
                elif event in ("receipt", "wrong"):
                    path = tmp_path / (proof["request"] + ".json")
                    pending = tmp_path / "pending"
                    pending.write_text(
                        json.dumps(
                            {
                                "request": proof["request"] if event == "receipt" else "other",
                                "contract": spec,
                                "state": "terminal_absent_fenced_exclusive",
                            }
                        )
                    )
                    pending.rename(path)

            timer = threading.Timer(delay, deliver)
            readers.append(timer)
            timer.start()
        return original(self, proof, **kwargs)

    monkeypatch.setattr(v.Reader, "read", observe)
    start = time.monotonic()
    try:
        run, res = submit([], 1)
        returned = time.monotonic() - start
        decision = None if res.ok else core.judge(run)
        decided = time.monotonic() - start
    finally:
        for timer in readers:
            timer.join()
    attempt, proof = db["q"]("SELECT attempt_id, verification FROM attempt")[0]
    comparison = v.reconcile(attempt)
    print(
        seconds,
        event,
        proof["active_seconds"],
        round(returned, 2),
        round(decided, 2),
        comparison["observed"],
    )
    assert db["q"]("SELECT verification FROM attempt") == [(proof,)]
    assert proof["active_seconds"] <= (25 if event == "capped" else seconds)
    assert res.ok == (event == "late" and seconds > 20)
    if decision:
        assert decision.retry == (event == "receipt")
    assert len(table.refresh().metadata.snapshots) == int(event in ("late", "capped"))
    assert comparison["observed"] == {"late": "complete", "capped": "complete", "receipt": "rejection observed"}.get(
        event, "pristine"
    )


@needs_db
def test_default_append_failure_never_replayed(db, job):
    run, res = job[0]([], 1, ordinary=True)
    assert not res.ok and not core.judge(run).retry
    with pytest.raises(v.ContractRequired):
        job[0](ROWS, attempt=2, ordinary=True)
    assert not job[2].refresh().metadata.snapshots


@needs_db
def test_default_unreadable_result(db, job, monkeypatch):
    probe = v.probe
    monkeypatch.setattr(
        v, "probe", lambda proof: v.UNAVAILABLE if "baseline" in proof else probe(proof)
    )
    run, result = job[0](ROWS, ordinary=True)
    assert not result.ok and not core.judge(run).retry
    assert db["q"]("SELECT verification->>'result' FROM attempt") == [(v.UNAVAILABLE,)]


@needs_db
@pytest.mark.parametrize("count", [None, 0])
def test_default_previous_snapshot_is_not_current_output(job, count):
    import pyarrow as pa

    job[2].append(
        pa.Table.from_pylist(ROWS), snapshot_properties={"spark.app.id": "local-1234567890123"}
    )
    assert job[0]([], ordinary=True, expected=count)[1].ok == (count == 0)


@needs_db
def test_read_only_example(db, job):
    import subprocess

    from psycopg2.extensions import make_dsn

    assert job[0](ROWS, 1)[1].ok
    ident = db["q"]("SELECT attempt_id FROM attempt")[0][0]
    env = dict(
        os.environ,
        REMEDIATOR_DB_DSN=make_dsn(
            os.environ["REMEDIATOR_TEST_DSN"], options="-c search_path=" + db["schema"]
        ),
    )
    output = subprocess.check_output(
        [sys.executable, "-m", "examples.reconcile_append", str(ident)],
        env=env,
        text=True,
        timeout=10,
    )
    record = json.loads(output)
    assert record["read_only"] and record["observed"] == "complete" and not record["presence_only"]


@needs_db
@pytest.mark.parametrize("seconds", [15, 25, 45])
@pytest.mark.parametrize("empty", [False, True])
def test_fast_controls(db, job, monkeypatch, seconds, empty):
    job[1]["seconds"] = seconds
    if empty:
        from remediator.jobtypes.spark import collector

        monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
        monkeypatch.setenv("REMEDIATOR_HISTORY_URL", "mock")
        monkeypatch.setattr(
            collector,
            "history",
            lambda path: (
                {"id": "local-1234567890123", "attempts": [{"completed": True}]}
                if path == "applications/local-1234567890123"
                else []
            ),
        )
    _, result = job[0]([] if empty else ROWS)
    proof = db["q"]("SELECT verification FROM attempt")[0][0]
    assert result.ok == (not empty)
    assert proof["result"] == ("missing output" if empty else "complete")
    assert proof["active_seconds"] < 5


@needs_db
def test_default_baseline_failure_prevents_submit(db, job, monkeypatch):
    monkeypatch.setattr(v, "probe", lambda proof: v.UNAVAILABLE)
    with pytest.raises(v.DeclarationHeld):
        job[0](ROWS, ordinary=True)
    assert not job[2].refresh().metadata.snapshots
    assert db["q"]("SELECT state,verification->>'result' FROM attempt") == [
        ("FAILED", "append baseline unavailable")
    ]


@needs_db
def test_default_wrong_history_cannot_prove_prewrite(job, db, monkeypatch):
    from remediator.jobtypes.spark import collector

    monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
    monkeypatch.setenv("REMEDIATOR_HISTORY_URL", "mock")
    monkeypatch.setattr(collector, "history", lambda path: (
        {"id": "another", "attempts": [{"completed": True}]}
        if path == "applications/local-1234567890123" else []
    ))
    run, res = job[0]([], 1, ordinary=True)
    assert not res.ok and not core.judge(run).retry
    assert db["q"]("SELECT verification->>'prewrite' FROM attempt") == [(None,)]


@needs_db
def test_default_wrong_request_is_not_success(job, db, tmp_path):
    driver = tmp_path / "driver.py"
    driver.write_text(driver.read_text().replace('os.environ.get("JR_REQUEST","plain")', '"other"'))
    run, result = job[0](ROWS, ordinary=True)
    assert not result.ok and not core.judge(run).retry
    assert db["q"]("SELECT verification->>'result' FROM attempt") == [("writer unverified",)]


@needs_db
def test_atomic_rejects_other_input_and_reused_request(db):
    import psycopg2
    from remediator import atomic_batch as batch

    def publish(key, request, rows):
        proof = {"request": request, "contract": {
            "business_key": key, "version": "one", "expected": v.digest(rows)}}
        return batch.publish(proof, rows)

    assert publish("first", "original", ROWS) == "complete"
    with pytest.raises(ValueError):
        publish("first", "different", ROWS[:1])
    with pytest.raises(psycopg2.errors.UniqueViolation):
        publish("other", "original", ROWS)
    assert db["q"]("SELECT business_key,records FROM jr_atomic_batch") == [("first", ROWS)]
    assert publish("other", "new", ROWS) == "complete"


@needs_db
@pytest.mark.skipif(os.getenv("JR_LOCAL_SPARK") != "1", reason="requires local PySpark 4.1")
@pytest.mark.parametrize(
    "case,size,minimum,rows",
    [
        ("empty", 0, 0, 0),
        ("filtered", 4, 9, 0),
        ("positive", 4, 2, 2),
        ("aggregate", 0, 0, 1),
        ("skip", 4, 9, None),
        ("existing", 4, 9, 0),
        ("version", 0, 0, 0),
        ("intermediate", 4, 9, 2),
    ],
)
def test_local_observed_append(db, job, tmp_path, case, size, minimum, rows, monkeypatch):
    import getpass
    from pathlib import Path

    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    port = int(os.environ["JR_TEST_PG_PORT"])
    schema = db["schema"]
    uri = f"postgresql+psycopg2://127.0.0.1:{port}/postgres?options=-csearch_path%3D{schema}"
    monkeypatch.setenv("PYICEBERG_CATALOG__CHECKS__URI", uri)
    cat = load_catalog("checks", type="sql", uri=uri, warehouse=(tmp_path / "jdbc").as_uri())
    monkeypatch.setenv("PYICEBERG_CATALOG__CHECKS__WAREHOUSE", (tmp_path / "jdbc").as_uri())
    cat.create_namespace("sales")
    table = cat.create_table("sales.export", schema=pa.schema([("id", pa.int64())]))
    if case == "existing":
        table.append(pa.Table.from_pylist(ROWS))
    driver = tmp_path / "load.py"
    script = (Path(__file__).resolve().parents[1] / "examples/empty_append.py").read_text()
    if case == "aggregate":
        script = script.replace(
            "source.filter(source.id >= int(lower))",
            'source.groupBy().count().withColumnRenamed("count","id")',
        )
    if case == "version":
        script = script.replace(
            "result.writeTo(target).append()",
            'result.writeTo(target).options(**{"snapshot-property.jr-input":"test-v1"}).append()',
        )
    if case == "intermediate":
        script = script.replace(
            "result.writeTo(target).append()",
            "result.collect()\n    source.limit(2).writeTo(target).append()",
        )
    if case == "skip":
        script = script.replace(
            "result.writeTo(target).append()", 'result.collect()\n    print("JR_EMPTY fake 0")'
        )
    driver.write_text(script)
    run = core.RunIdentity(
        "orders", RUN, 1, scheduler=config.SCHEDULER, workflow_id=DAG, task_id=TASK
    )
    args = [
        "--master",
        "local[1]",
        "--driver-memory",
        "512m",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.driver.bindAddress=127.0.0.1",
        "--conf",
        "spark.driver.host=127.0.0.1",
        "--conf",
        f"spark.sql.warehouse.dir={tmp_path.as_uri()}/spark",
        "--jars",
        os.environ["JR_TEST_SPARK_JARS"],
        "--conf",
        "spark.sql.catalog.checks=org.apache.iceberg.spark.SparkCatalog",
        "--conf",
        "spark.sql.catalog.checks.type=jdbc",
        "--conf",
        f"spark.sql.catalog.checks.jdbc.user={getpass.getuser()}",
        "--conf",
        f"spark.sql.catalog.checks.uri=jdbc:postgresql://127.0.0.1:{port}/postgres?currentSchema={schema}",
        "--conf",
        f"spark.sql.catalog.checks.warehouse={tmp_path.as_uri()}/jdbc",
        str(driver),
        "checks.sales.export",
        str(size),
        str(minimum),
    ]
    messages = []
    result = spark_submit.submit(
        "orders", args, run=run, emit=messages.append, spark_submit="spark-submit"
    )
    state, proof = db["q"]("SELECT state,verification FROM attempt")[0]
    table.refresh()
    print(
        case,
        result.rc,
        proof["result"],
        proof.get("observation", {}).get("rows"),
        state,
        len(table.metadata.snapshots),
    )
    assert result.ok == (rows is not None), [
        m for m in messages if "Exception" in m or "Error" in m
    ][:5]
    if rows is None:
        assert state == "FAILED" and not table.metadata.snapshots and not proof.get("observation")
        return
    assert state == "COMPLETED" and proof["observation"]["rows"] == rows
    assert len(table.metadata.snapshots) == 1 + int(case == "existing")
    assert (
        table.current_snapshot().summary.additional_properties["jr-observation"]
        == proof["observation"]["token"]
    )
    assert table.scan().to_arrow().num_rows == rows + (2 if case == "existing" else 0)
    if case == "version":
        assert proof["observation"]["version"] == "test-v1"
