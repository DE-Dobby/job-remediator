"""Judge a failed attempt and leave one changed setting for the next one.

Collection and classification are reused from collector and classifier. This module
adds three things:
    job_overrides   the settings the next attempt reads; they accumulate per job
    runs            per-attempt outcome, linking suggestion to applied value to result
    stop conditions a lever at its ceiling, no progress, or config cannot help
"""
from __future__ import annotations

import hashlib
import json
import sys

from remediator import classifier, collector, config
from remediator.errors import JobNotFound

MAX_TRIES = config.MAX_TRIES
NODE_HEADROOM_MB = config.NODE_HEADROOM_MB


def app_prefix(job: str, dag_run_id: str, try_number: int) -> str:
    """Build the SparkApplication name prefix for one attempt.

    The operator appends eight random characters to it. Airflow's own labels do not
    reach the driver pod, so attempts are told apart by this
    prefix instead.

    Args:
        job: job name.
        dag_run_id: Airflow DAG run id.
        try_number: attempt number, starting at 1.
    """
    token = hashlib.sha1(dag_run_id.encode()).hexdigest()[:8]
    return f"{job.replace('_', '-')}-{token}-t{try_number}"


def find_app(prefix: str) -> str | None:
    """Return the most recent SparkApplication whose name starts with prefix."""
    data = collector.kubectl_json("-n", collector.NAMESPACE, "get", "sparkapplications")
    cands = [i for i in data.get("items", [])
             if i["metadata"]["name"].startswith(prefix)]
    if not cands:
        return None
    cands.sort(key=lambda i: i["metadata"].get("creationTimestamp", ""))
    return cands[-1]["metadata"]["name"]


# ---------------------------------------------------------------- overrides

def read_overrides(conn, job: str, run_key: str) -> list[dict]:
    """Return the settings an attempt of this run should apply, one per target_path.

    Two kinds of row apply: verified ones (an earlier run of the job succeeded with
    them) and the ones this run's own judgments wrote. For one target_path this run's
    row wins, then the most recently verified.

    A pending row from another run is never applied: that run stopped or failed, so
    its value was not shown to work.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (target_path)
                   target_path, value, from_failure_id, run_key, succeeded_at
            FROM job_overrides
            WHERE job_name = %s AND (run_key = %s OR succeeded_at IS NOT NULL)
            ORDER BY target_path, (run_key = %s) DESC, succeeded_at DESC NULLS LAST""",
                    (job, run_key, run_key))
        rows = cur.fetchall()
    return [{"target_path": r[0], "value": r[1], "from_failure_id": r[2],
             "run_key": r[3], "succeeded_at": r[4]} for r in rows]


def write_override(conn, job: str, run_key: str, path: str, value: str,
                   failure_id: int | None) -> None:
    """Record one changed setting for the later attempts of this run.

    Settings accumulate: a second lever adds a row and the first one stays. Moving the
    same lever another step updates this run's row for it.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO job_overrides (job_name, target_path, run_key, value, from_failure_id)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (job_name, target_path, run_key) DO UPDATE
              SET value = EXCLUDED.value, from_failure_id = EXCLUDED.from_failure_id,
                  created_at = now(), succeeded_at = NULL""",
                    (job, path, run_key, value, failure_id))
    conn.commit()


def mark_overrides_succeeded(conn, job: str, run_key: str) -> int:
    """Mark this run's overrides as verified: the run succeeded with them.

    Verified rows are kept, not deleted: removing them would make the next scheduled
    run fail the same way. They stay until a human folds the values into the job.

    Returns:
        How many overrides were verified.
    """
    with conn.cursor() as cur:
        cur.execute("UPDATE job_overrides SET succeeded_at = now() "
                    "WHERE job_name = %s AND run_key = %s AND succeeded_at IS NULL",
                    (job, run_key))
        n = cur.rowcount
    conn.commit()
    return n


# ---------------------------------------------------------------- runs

def start_run(conn, run_id: str, job: str, applied: dict | None, run_key: str | None = None,
              attempt: int | None = None, parent_failure_id: int | None = None) -> None:
    """Record at submit time what this run ran with.

    The outcome is filled in later by record_run. The value decided by a judgment
    belongs to the *next* run, so writing it here would be wrong.

    Args:
        parent_failure_id: the failure this attempt responds to, i.e. the one whose
            judgment produced the newest setting it applies.
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO runs (run_id, job_name, app_name, applied_overrides, run_key,
                              attempt, parent_failure_id, state, submitted_by)
            VALUES (%s,%s,%s,%s,%s,%s,%s,'SUBMITTED','airflow')
            ON CONFLICT (run_id) DO UPDATE
              SET applied_overrides = EXCLUDED.applied_overrides,
                  run_key = EXCLUDED.run_key, attempt = EXCLUDED.attempt,
                  parent_failure_id = EXCLUDED.parent_failure_id""",
                    (run_id, job, run_id,
                     json.dumps(applied, ensure_ascii=False) if applied else None,
                     run_key, attempt, parent_failure_id))
    conn.commit()


def record_run(conn, run_id: str, job: str, app: str | None, state: str,
               ev: dict | None, run_key: str | None = None,
               attempt: int | None = None) -> None:
    """Fill in a run's outcome: state, duration and core-hours.

    core_hours is executor cores times instances times the run's duration. What the
    run was submitted with (applied_overrides, parent_failure_id) is start_run's to
    write and is left alone here.
    """
    duration = core_hours = None
    if ev:
        cfg = ev["config"]
        cores = (cfg.get("executor_cores") or 0) * (cfg.get("executor_instances") or 0)
        duration = ev.get("duration_s")
        if duration and cores:
            core_hours = round(cores * duration / 3600, 6)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO runs (run_id, job_name, app_name, run_key, attempt,
                              state, duration_s, core_hours, submitted_by)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'airflow')
            ON CONFLICT (run_id) DO UPDATE
              SET state = EXCLUDED.state, app_name = EXCLUDED.app_name,
                  duration_s = EXCLUDED.duration_s, core_hours = EXCLUDED.core_hours""",
                    (run_id, job, app, run_key, attempt, state, duration, core_hours))
    conn.commit()


# ---------------------------------------------------------------- stop conditions

_K8S_UNIT = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40,
             "K": 10**3, "M": 10**6, "G": 10**9, "T": 10**12}


def _k8s_mb(v: str | None) -> int:
    """k8s quantity ('3584Mi', '1Gi') → MiB.

    classifier._num must not be used here: '1m' is 1MiB to Spark but a milli-unit to k8s.
    """
    if not v:
        return 0
    t = str(v).strip()
    for suf, mul in _K8S_UNIT.items():
        if t.endswith(suf):
            try:
                return int(float(t[: -len(suf)]) * mul / 2**20)
            except ValueError:
                return 0
    try:
        return int(float(t) / 2**20)
    except ValueError:
        return 0


def node_free_mb() -> int:
    """Return the free memory in MiB of the most spacious schedulable node.

    allocatable alone is not enough: the requests of running pods have to be subtracted
    to get the memory an executor could actually be given.
    """
    nodes = collector.kubectl_json("get", "nodes").get("items", [])
    free = {}
    for n in nodes:
        if any(t.get("effect") == "NoSchedule" for t in (n["spec"].get("taints") or [])):
            continue
        free[n["metadata"]["name"]] = _k8s_mb(n["status"]["allocatable"].get("memory"))

    pods = collector.kubectl_json(
        "get", "pods", "-A",
        "--field-selector=status.phase!=Succeeded,status.phase!=Failed").get("items", [])
    for p in pods:
        node = p["spec"].get("nodeName")
        if node not in free:
            continue
        for c in p["spec"].get("containers", []):
            req = ((c.get("resources") or {}).get("requests") or {}).get("memory")
            free[node] -= _k8s_mb(req)

    best = max(free.values(), default=0)
    return max(0, best - NODE_HEADROOM_MB)


def _spark_mib(v) -> int:
    """Spark memory setting ('640m', '1g', '512') → MiB. A bare number is MiB."""
    if v in (None, ""):
        return 0
    t = str(v).strip().lower()
    try:
        return int(float(t))
    except ValueError:
        n = classifier._num(t)
        return int(n / 2**20) if n else 0


def default_overhead_mb(cfg: dict, memory_mb: int) -> int:
    """Return the memoryOverhead Spark uses when the job does not set one.

    Spark takes max(minMemoryOverhead, factor x executor memory). The floor is 384MiB.
    The factor is 0.1, or 0.4 on Kubernetes for a non-JVM (Python, R) application,
    unless the job sets a factor itself.
    """
    conf = cfg.get("conf") or {}
    factor = (conf.get("spark.executor.memoryOverheadFactor")
              or conf.get("spark.kubernetes.memoryOverheadFactor"))
    try:
        factor = float(factor)
    except (TypeError, ValueError):
        factor = 0.4 if cfg.get("app_type") in ("Python", "R") else 0.1
    floor = _spark_mib(conf.get("spark.executor.minMemoryOverhead")) or 384
    return max(floor, int(memory_mb * factor))


def executor_total_mb(cfg: dict, path: str, value: str) -> int:
    """Return the executor container's memory request in MiB once the value is applied.

    The container asks for memory + memoryOverhead + pyspark.memory.

    Args:
        cfg: the failed run's config snapshot.
        path: the lever's target_path.
        value: the value the suggestion would set.
    """
    conf = cfg.get("conf") or {}
    parts = {
        "executor.memory": cfg.get("executor_memory") or conf.get("spark.executor.memory"),
        "executor.memoryOverhead": (cfg.get("executor_overhead")
                                    or conf.get("spark.executor.memoryOverhead")),
        "conf.spark.executor.pyspark.memory": conf.get("spark.executor.pyspark.memory"),
    }
    if path in parts:
        parts[path] = value
    memory = _spark_mib(parts["executor.memory"]) or 1024      # Spark's default is 1g
    overhead = parts["executor.memoryOverhead"]
    overhead_mb = _spark_mib(overhead) if overhead else default_overhead_mb(cfg, memory)
    return memory + overhead_mb + _spark_mib(parts["conf.spark.executor.pyspark.memory"])


def exceeds_node(cfg: dict, path: str, value: str) -> int | None:
    """Return the node's free MiB if applying this value would not fit, else None.

    A free value of 0 means the nodes could not be read; nothing is concluded from it.
    """
    free = node_free_mb()
    if free and executor_total_mb(cfg, path, value) > free:
        return free
    return None


def stop_reason(conn, job: str, try_number: int, cls: dict, sug: dict,
                cfg: dict, prev: dict | None) -> str | None:
    """Return the reason not to retry, or None to retry."""
    if try_number >= MAX_TRIES:
        return f"reached the maximum of {MAX_TRIES} attempts"
    if "suggest_path" not in sug:
        return sug.get("no_suggest_reason", "no suggestion")
    free = exceeds_node(cfg, sug["suggest_path"], sug["suggest_to"])
    if free:
        return (f"{sug['suggest_path']}={sug['suggest_to']} exceeds the node's free memory "
                f"({free}MiB): the pod would stay Pending forever")
    # A repeated cause is normal: the lever moves one step at a time. Stop only when
    # there is no progress, i.e. the same suggestion comes back.
    if (prev and prev["error_code"] == cls["error_code"]
            and prev["suggest_path"] == sug["suggest_path"]
            and prev["suggest_to"] == sug["suggest_to"]):
        return (f"same cause ({cls['error_code']}) with the same suggestion "
                f"({sug['suggest_path']}={sug['suggest_to']}): no progress")
    return None


def previous_attempt(conn, job: str, dag_run_id: str, try_number: int) -> dict | None:
    """Return the cause and suggestion of the previous attempt in this DAG run.

    Scoped to this run on purpose. Looking at the job's whole history would stop the
    very first attempt as a "repeat" whenever an older run had the same cause.
    """
    if try_number <= 1:
        return None
    with conn.cursor() as cur:
        cur.execute("""SELECT error_code, suggest_path, suggest_to FROM failures
                       WHERE job_name = %s AND run_key = %s AND attempt = %s
                       ORDER BY collected_at DESC LIMIT 1""",
                    (job, dag_run_id, try_number - 1))
        row = cur.fetchone()
    if not row:
        return None
    return {"error_code": row[0], "suggest_path": row[1], "suggest_to": row[2]}


# ---------------------------------------------------------------- safety net

def reconcile(conn, job: str, dag_run_id: str, try_number: int, log=print) -> int:
    """Collect any SparkApplication from an earlier attempt that was never judged.

    When the worker dies the retry policy does not run at that moment. The
    CR that attempt submitted survives with nobody having classified it.

    Returns:
        How many failures were picked up.
    """
    picked = 0
    for t in range(1, try_number):
        app = find_app(app_prefix(job, dag_run_id, t))
        if not app:
            continue
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM failures WHERE app_name = %s", (app,))
            if cur.fetchone():
                continue
        try:
            ev = collector.collect(app)
            if ev["state"] != "FAILED":
                continue
            cls = classifier.classify(ev)
            sug = classifier.suggest(conn, cls["error_code"], ev["config"],
                                     cls["failure_mode"])
            classifier.store(conn, ev, cls, sug, job, dag_run_id, t)
            log(f"safety net: picked up attempt {t}'s unjudged failure - {app} -> {cls['error_code']}")
            picked += 1
        except JobNotFound as exc:
            log(f"safety net: could not collect {app} - {exc}")
    return picked


# ---------------------------------------------------------------- entry point

def judge(job: str, dag_run_id: str, try_number: int, log=print) -> dict:
    """Judge one failed attempt: collect, classify, suggest, store, decide.

    Args:
        job: job name.
        dag_run_id: Airflow DAG run id.
        try_number: attempt number, starting at 1.
        log: where to write progress lines.

    Returns:
        retry (bool), reason, and the error_code, failure_id and the setting this
        judgment changed (applied).
    """
    prefix = app_prefix(job, dag_run_id, try_number)
    app = find_app(prefix)
    if not app:
        return {"retry": False, "reason": f"no SparkApplication found with prefix {prefix}"}

    ev = collector.collect(app)
    cls = classifier.classify(ev)
    conn = classifier.connect()
    try:
        sug = classifier.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"])
        fid = classifier.store(conn, ev, cls, sug, job, dag_run_id, try_number)
        log(f"judged {app} -> {cls['error_code']}"
            f"{'/' + cls['failure_mode'] if cls.get('failure_mode') else ''}"
            f" (failure_id={fid})")

        prev = previous_attempt(conn, job, dag_run_id, try_number)
        stop = stop_reason(conn, job, try_number, cls, sug, ev["config"], prev)
        applied = None
        if not stop:
            write_override(conn, job, dag_run_id, sug["suggest_path"], sug["suggest_to"], fid)
            applied = {sug["suggest_path"]: sug["suggest_to"]}
            log(f"override {sug['suggest_path']} "
                f"{sug['suggest_from']} → {sug['suggest_to']}")
        else:
            log(f"stop: {stop}")

        record_run(conn, app, job, app, ev["state"], ev, dag_run_id, try_number)
        return {"retry": not stop, "reason": stop or "retrying with the adjustment",
                "error_code": cls["error_code"], "failure_id": fid, "applied": applied}
    finally:
        conn.close()


def main() -> int:
    """CLI entry point: remediate.py <job> <dag_run_id> <try_number>."""
    if len(sys.argv) != 4:
        raise SystemExit("usage: remediate.py <job> <dag_run_id> <try_number>")
    r = judge(sys.argv[1], sys.argv[2], int(sys.argv[3]))
    print(json.dumps(r, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
