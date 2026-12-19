"""Exercise the wrapper, SQL ledger and policy with a local Iceberg table."""

# ruff: noqa: F811
import json
import os
import sys
from types import SimpleNamespace

import pytest

from remediator import config, core, ledger, spark_submit
from remediator import verification as v
from remediator.jobtypes import tasklog
from tests.test_flow_db import db  # noqa: F401
from tests.test_rerun_race_db import DAG, RUN, TASK, airflow  # noqa: F401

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
        "seconds": 5,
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
      "jr-request":os.environ["JR_REQUEST"],"jr-input":sys.argv[2],"spark.app.id":"local-1234567890123"})
else:
    print("JR_EMPTY",os.environ["JR_REQUEST"],sys.argv[2])
if int(sys.argv[3]):
    print("java.net.SocketException: Connection reset")
sys.exit(int(sys.argv[3]))
""")

    def submit(rows, rc=0, attempt=1, version="input-v2"):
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
            verification=spec,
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
    original = v.absence

    def reject(proof, outputs):
        monkeypatch.setattr(v, "absence", original)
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
        return original(proof, outputs)

    monkeypatch.setattr(v, "absence", reject)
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
@pytest.mark.parametrize("same_request", [True, False])
def test_delayed_append(job, monkeypatch, same_request):
    import threading

    import pyarrow as pa

    submit, spec, table = job
    spec["seconds"] = 8
    original = v.probe

    def delayed(proof, wait=False):
        if not wait:
            return original(proof)
        summary = {
            "jr-request": proof["request"] if same_request else "another-request",
            "jr-input": spec["version"],
            "spark.app.id": "local-1234567890123",
        }
        timer = threading.Timer(
            1, lambda: table.append(pa.Table.from_pylist(ROWS), snapshot_properties=summary)
        )
        timer.start()
        try:
            return original(proof, wait=True)
        finally:
            timer.join()

    monkeypatch.setattr(v, "probe", delayed)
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
def test_verified_prewrite_oom_keeps_adjustment(job, tmp_path, monkeypatch):
    from tests.test_spark_submit import BROADCAST

    monkeypatch.setattr(config, "WRITE_EVIDENCE", "on")
    run, res = job[0]([], 1)
    assert not res.ok
    path = tmp_path / tasklog.unit_name(run)
    records = [json.loads(line) for line in path.read_text().splitlines()]
    for r in records:
        if r["event"].startswith("spark| java.net.SocketException"):
            r["event"] = "spark| " + BROADCAST
    records.insert(
        -1,
        dict(
            records[0], event='spark-submit orders: writes {"state":"none","code":"no_write_query"}'
        ),
    )
    path.write_text("\n".join(json.dumps(r) for r in records))
    decision = core.judge(run)
    assert decision.retry and "driver.memory" in decision.applied, decision.reason


@needs_db
def test_unreadable_after_exit_never_verifies(db, job, monkeypatch):
    probe = v.probe
    monkeypatch.setattr(
        v, "probe", lambda proof, wait=False: "verification unavailable" if wait else probe(proof)
    )
    run, res = job[0](ROWS)
    assert not res.ok and not core.judge(run).retry
    assert db["q"]("SELECT state FROM attempt") == [("FAILED",)]
