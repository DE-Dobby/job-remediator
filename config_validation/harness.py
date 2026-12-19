"""Run workloads on Spark with the remediator's real code in the loop.

    run_raw(case, cfg)          one spark-submit, no remediator: for the oracle and baselines
    run_loop(case, rules, ...)  the remediator loop: the spark-submit wrapper, the Airflow
                                task-log collector, core.judge and the rules, on an
                                in-memory ledger (the one the tests use)

A config is {target_path: value} in the rules' own paths: executor.memory,
driver.memory, conf.<spark key>. Runtime here: a Spark Standalone master and worker from the pip pyspark
(cluster.py), real executor JVMs with their own -Xmx; see docs/config-validation.md for
what that cannot reproduce.
"""
from __future__ import annotations

import json
import os
import pathlib
import re
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
DATA = pathlib.Path(os.environ.get(
    "CV_DATA", pathlib.Path.home() / "job-remediator-data" / "config-validation"))
JAVA_HOME = os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
SPARK_HOME = os.environ.get("SPARK_HOME") or str(
    next((ROOT / ".venv" / "lib").glob("python3*/site-packages/pyspark")))
WORKLOAD = str(ROOT / "config_validation" / "workload.py")
EXECUTORS = 2                            # 2 executors x 1 core on a Standalone worker
MAX_FAILURES = "2"                       # spark.task.maxFailures, the same for every run
BASE_CONF = {"spark.ui.enabled": "false", "spark.task.maxFailures": MAX_FAILURES,
             "spark.sql.adaptive.enabled": "true", "spark.eventLog.enabled": "true",
             "spark.executor.processTreeMetrics.enabled": "true"}


def lane_of(master: str) -> int:
    """The lane (cluster) a master URL belongs to: ports 7077, 7087, ..."""
    return (int(master.rsplit(":", 1)[1]) - 7077) // 10


def events_dir(lane: int) -> pathlib.Path:
    """Event logs per lane (two masters can hand out the same application id), each read
    by its own History Server."""
    return DATA / "eventlogs" / f"lane{lane}"


def history_url(lane: int) -> str:
    return f"http://127.0.0.1:{18080 + lane}/api/v1"

SIZE = re.compile(r"^(\d+(?:\.\d+)?)([kmgt]?)b?$", re.I)


def mib(v) -> float:
    m = SIZE.match(str(v).strip())
    if not m:
        return float(v)
    n, u = float(m.group(1)), m.group(2).lower()
    return n * {"": 1 / 1048576, "k": 1 / 1024, "m": 1, "g": 1024, "t": 1048576}[u]


def env() -> dict:
    e = dict(os.environ)
    e.update(JAVA_HOME=JAVA_HOME, SPARK_HOME=SPARK_HOME, PYSPARK_PYTHON=sys.executable,
             PATH=f"{SPARK_HOME}/bin:{JAVA_HOME}/bin:" + e.get("PATH", ""))
    e.pop("SPARK_CONF_DIR", None)
    return e


def build_args(case: dict, cfg: dict, master: str) -> list[str]:
    """spark-submit arguments for a case at a config."""
    c = {**case["start"], **cfg}
    cores = int(case.get("cores", 1))
    args = ["--master", master, "--total-executor-cores", str(EXECUTORS * cores),
            "--executor-cores", str(cores), "--driver-memory", str(c.get("driver.memory", "1g")),
            "--executor-memory", str(c.get("executor.memory", "1g"))]
    confs = dict(BASE_CONF)
    confs["spark.eventLog.dir"] = f"file://{events_dir(lane_of(master))}"
    for k, v in c.items():
        if k.startswith("conf."):
            confs[k[5:]] = v
        elif k == "executor.memoryOverhead":
            confs["spark.executor.memoryOverhead"] = v
        elif k == "driver.memoryOverhead":
            confs["spark.driver.memoryOverhead"] = v
    for k, v in sorted(confs.items()):
        args += ["--conf", f"{k}={v}"]
    return args + [WORKLOAD, case["kind"], *case["params"]]


def cost(cfg: dict, case: dict, seconds: float) -> dict:
    """Core-hours and GB-hours for one attempt, from what was asked for (not measured)."""
    c = {**case["start"], **cfg}
    cores = EXECUTORS * int(case.get("cores", 1)) + 1
    gb = (EXECUTORS * mib(c.get("executor.memory", "1g")) + mib(c.get("driver.memory", "1g"))) / 1024
    return {"core_h": cores * seconds / 3600, "gb_h": gb * seconds / 3600}


def _fresh_disk(case: dict) -> None:
    """A case that runs on the small volume (config_validation/disk.py) starts each attempt
    with it empty."""
    if case.get("small_disk"):
        from config_validation import disk
        disk.clear()


def run_raw(case: dict, cfg: dict, tag: str, master: str, timeout: int = 400) -> dict:
    """One spark-submit with no remediator. Returns rc, seconds and the log's path."""
    _fresh_disk(case)
    args = build_args(case, cfg, master)
    logdir = DATA / "runs" / "raw"
    logdir.mkdir(parents=True, exist_ok=True)
    path = logdir / f"{re.sub(r'[^A-Za-z0-9._=-]+', '_', tag)}.log"
    t0 = time.monotonic()
    try:
        with open(path, "w") as f:
            p = subprocess.run(["spark-submit", *args], stdout=f, stderr=subprocess.STDOUT,
                               env=env(), timeout=timeout)
        rc = p.returncode
    except subprocess.TimeoutExpired:
        rc = 124
    secs = time.monotonic() - t0
    return {"rc": rc, "ok": rc == 0, "seconds": round(secs, 1), "log": str(path),
            "cfg": cfg, **cost(cfg, case, secs)}


# ---------------------------------------------------------------- the remediator loop

def _setup(rules_file: pathlib.Path | None, log_dir: pathlib.Path, max_tries: int):
    """Wire core to an in-memory ledger, the spark job type reading task logs, and a rule
    set (default: the repo's own seed as tests/fixtures/rules.json)."""
    sys.path.insert(0, str(ROOT))
    from remediator import config, core, jobtypes, rules
    from tests.conftest import FakeLedger
    data = json.loads(pathlib.Path(rules_file or ROOT / "tests/fixtures/rules.json").read_text())
    fake = FakeLedger(provenance=data["provenance"], rules=data["rules"])
    core.ledger = fake
    by_code = lambda code: (data["retryable"].get(code),
                            [r for r in data["rules"] if r["error_code"] == code])
    rules.load = lambda conn, code: by_code(code)
    config.GRAPH = "off"
    config.ADVICE = "off"
    config.SPARK_COLLECTOR = "airflow_log"
    config.AIRFLOW_LOG_SOURCE = "dir"
    config.AIRFLOW_LOG_DIR = str(log_dir)
    config.RERUN_UNKNOWN = "allow"         # the workloads write to a noop sink
    config.MAX_TRIES = max_tries
    return core, jobtypes.get("spark")


def _write_task_log(lines: list[str], run, failed: bool, log_dir: pathlib.Path) -> None:
    from remediator.jobtypes import tasklog
    recs = [{"event": ln, "level": "info", "timestamp": f"2026-01-01T10:00:{i % 60:02d}Z"}
            for i, ln in enumerate(lines)]
    if failed:
        recs.append({"event": tasklog.FAILED_EVENT, "level": "error", "logger": "task",
                     "timestamp": "2026-01-01T10:01:00Z",
                     "error_detail": [{"exc_type": "RuntimeError", "exc_value": "rc=1"}]})
    path = log_dir / tasklog.unit_name(run)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in recs))


def run_loop(case: dict, master: str, tag: str, rules_file=None, max_tries: int = 3,
             history: bool = True) -> dict:
    """Play the remediator loop from the case's start config until success or a stop.

    Every attempt is a real spark-submit through remediator.spark_submit.submit, judged
    by core.judge on the task log the wrapper wrote. Returns one record per attempt and
    the totals.
    """
    log_dir = DATA / "runs" / "loop" / re.sub(r"[^A-Za-z0-9._=-]+", "_", tag)
    import shutil
    shutil.rmtree(log_dir, ignore_errors=True)
    log_dir.mkdir(parents=True)
    core, jt = _setup(rules_file, log_dir, max_tries)
    from remediator import spark_submit
    base = build_args(case, {}, master)
    attempts, settings_seen, decision = [], [], None
    t_all = time.monotonic()
    for n in range(1, max_tries + 1):
        run = core.RunIdentity(case["id"], "cv-run", n, scheduler="cv", workflow_id="cv",
                               task_id=case["id"])
        lines: list[str] = []
        _fresh_disk(case)
        res = spark_submit.submit(case["id"], base, run=run, emit=lines.append, echo=False,
                                  env=env(), history_url=history_url(lane_of(master)) if history else None, spark_submit="spark-submit")
        (log_dir / f"attempt{n}.txt").write_text("\n".join(lines))
        rec = {"attempt": n, "rc": res.rc, "seconds": res.seconds, "settings": res.settings,
               **cost(res.settings, case, res.seconds)}
        if res.rc == 0:
            attempts.append(rec)
            break
        _write_task_log(lines, run, True, log_dir)
        decision = core.judge(run, log=lambda m: None, jev_client=None, llm_client=None)
        core.stop_unit(run, log=lambda m: None)
        last = core.ledger.decisions[-1] if core.ledger.decisions else {}
        rec.update(error_code=decision.error_code, action=decision.action,
                   applied=decision.applied, reason=decision.reason[:300],
                   retry=decision.retry, mode=last.get("failure_mode"))
        attempts.append(rec)
        if not decision.retry:
            break
    ok = attempts[-1]["rc"] == 0
    changed: dict = {}
    for a in attempts:
        for k, v in (a.get("applied") or {}).items():
            changed[k] = v
    final = attempts[-1]["settings"] if ok else None
    return {"case": case["id"], "tag": tag, "ok": ok, "attempts": len(attempts),
            "records": attempts, "changed": changed,
            "final_cfg": {**case["start"], **(final or {})} if ok else None,
            "seconds": round(time.monotonic() - t_all, 1),
            "core_h": sum(a["core_h"] for a in attempts),
            "gb_h": sum(a["gb_h"] for a in attempts),
            "stopped": None if ok else (decision.reason[:200] if decision else None)}
