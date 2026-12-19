"""Turn the signals collected for a failed SparkApplication into an error_code and a
failure_mode.

error_code is the unit a rule acts on, failure_mode is for aggregation.
Classification lives in code; remediation rules live in Postgres (see rules.py).

Two kinds of branch. The memory and shuffle branches weigh several signals against each
other (exit codes, stage shape, the plan) and were checked against reproduction jobs.
The branches after them go by a name alone: a pod status field, or an exception class or
error condition listed in patterns.py. Those were not reproduced on a cluster.

A third kind does not start from a failure at all: an attempt the scheduler ended
because its deadline passed (evidence with signal 'timeout' and a `live` part). It is
classified from what the job was doing when it was looked at (_timed_out), and never by
the crash branches: an exception in the log of a job that was still running did not
end it. Of its four types, hang_no_executors and hang_stuck_stage were run on a
cluster; hang_stuck_commit and timeout_unknown were not.
"""
from __future__ import annotations

import re

from remediator import config
from remediator.jobtypes import tasklog
from remediator.jobtypes.spark import patterns

SKEW_RATIO = 5          # heaviest partition / median of the others, at or above: skew
# A partition's shuffle bytes as a share of the heap one task has (executor memory /
# cores), at or above: the partitions are too few for the data. Shuffle bytes are
# serialized and compressed; as rows in memory they are several times larger, so a
# quarter of the heap on disk is a partition a task cannot hold.
OVERSIZE_RATIO = 0.25
# Container waiting reasons that mean the image cannot be had (Kubernetes "Images" doc)
IMAGE_REASONS = ("ImagePullBackOff", "ErrImagePull", "InvalidImageName", "ErrImageNeverPull")
# DisruptionTarget condition reasons (Kubernetes "Pod disruption conditions")
DISRUPTIONS = ("PreemptionByScheduler", "TerminationByKubelet", "EvictionByEvictionAPI",
               "DeletionByTaintManager")
# Share of a stuck stage's tasks that are done, at or above: a few tasks hold it back
STRAGGLER_DONE = 0.9


# A maintenance task's own guard: more candidates to delete than its cap allows, so it
# refuses and asks for a human. The phrase is the one the production maintenance job
# raises ("고아 후보 <found>개 > <cap> -> 수동 확인 필요"); the numbers are (found, cap).
CANDIDATE_CAP_RE = re.compile(r"후보 (\d+)개 > (\d+)")
# spark-submit exit code of a driver that stopped itself to protect a running ingest
# (that job's driver: 0 ok, 2 a statement failed, 3 stopped for the ingest, 4 bad plan)
RC_INGEST_PROTECTION = 3


def _task_failure(task: dict, why: list[str]) -> tuple[str, str] | None:
    """Return (error_code, failure_mode) when the scheduler task itself says why it
    ended, or None. Only evidence from a task log has a `task` (airflow_log.py).

    These come before every Spark branch: in each of them Spark either did not run or
    was not what failed, so nothing in the driver output can outweigh them.
    """
    if task.get("not_started"):
        why.append("the task runner could not reach the scheduler's API: the task body "
                   "never ran, nothing was submitted")
        return "scheduler_api_unreachable", "execution_api"
    rc = task.get("rc")
    if rc == RC_INGEST_PROTECTION:
        why.append("spark-submit exited rc=3: the driver stopped itself to protect the "
                   "running ingest")
        return "ingest_protection", "submit_rc3"
    cap = CANDIDATE_CAP_RE.search(task.get("message") or "")
    if cap and rc is None:
        why.append(f"the task's own guard refused: {cap.group(1)} candidates, cap "
                   f"{cap.group(2)}; every spark-submit exited rc=0")
        return "maintenance_guard", "candidate_cap"
    if rc is not None:
        why.append(f"spark-submit exited rc={rc}")
    return None


def _deadline(task: dict) -> bool:
    """True if the task was ended by Airflow's execution_timeout (AirflowTaskTimeout)."""
    return "AirflowTaskTimeout" in (task.get("exception") or "") or (
        "Timeout, PID" in (task.get("message") or ""))


def _task_deadline(ev: dict, why: list[str]) -> tuple[str, str]:
    """Return (error_code, failure_mode) for a spark-submit that the task's execution_timeout
    ended, from the task log (airflow_log.py): there is no live job to read.

        hang_no_executors   the driver said "Initial job has not accepted any resources" and
                            no task ever finished. `standalone_too_large` when the master's
                            workers are all smaller than one executor, `standalone_no_resources`
                            otherwise (the cores are taken, or no worker is up)
        timeout_hung        tasks finished before, and none for REMEDIATOR_HANG_IDLE_S
        timeout_slow        a task finished within that long of the deadline
        timeout_unknown     no task is known to have finished and nothing else says what the
                            job was doing: Spark logs at WARN by default, so give it INFO, or
                            let this process read its event log (docs/small-team-setup.md)
    """
    prog = ev.get("progress") or {}
    cfg = ev.get("config") or {}
    why.append("the task's execution_timeout ended the attempt while spark-submit ran")
    if prog.get("no_resources") and not prog.get("last_task_at"):
        workers = (ev.get("standalone") or {}).get("workers") or []
        biggest = max((w.get("memory") or 0 for w in workers), default=0)
        want = _mib(cfg.get("executor_memory"))
        why.append(f"the driver said {prog['no_resources']} time(s) that no worker accepted its "
                   f"job, and no task finished")
        if biggest and want and want > biggest:
            why.append(f"executors ask for {want}MiB; the largest worker has {biggest}MiB")
            return "hang_no_executors", "standalone_too_large"
        return "hang_no_executors", "standalone_no_resources"
    last, end = prog.get("last_task_at"), prog.get("failed_at")
    idle = tasklog.seconds(last, end) if last and end else None
    if idle is None:
        why.append("no finished task is known (no 'Finished task' line in the output, no readable "
                   "event log): what the job was doing is not known")
        return "timeout_unknown", "no_progress_evidence"
    via = prog.get("source") or "the log"
    if idle >= config.HANG_IDLE_S:
        why.append(f"the last task finished {idle:.0f}s before the deadline (limit "
                   f"{config.HANG_IDLE_S}s, from {via})")
        return "timeout_hung", "spark_no_progress"
    why.append(f"a task finished {idle:.0f}s before the deadline (from {via}): slow, not hung")
    return "timeout_slow", "spark_progressing"


def _evicted(pod: dict) -> bool:
    """Return True if the pod was taken away by the cluster, not ended by the job."""
    return pod.get("pod_reason") == "Evicted" or pod.get("disruption") in DISRUPTIONS


def _never_started(ev: dict, test) -> tuple[str, dict] | None:
    """Return ('driver' | 'executor', pod) if the job could not start for `test`'s reason.

    The driver counts on its own. Executors count only when it holds for every one of
    them: a job that ran on three executors while a fourth stayed Pending did not fail
    because of the fourth.
    """
    driver = ev.get("driver") or {}
    if test(driver):
        return "driver", driver
    executors = ev["executors"]
    if executors and all(test(e) for e in executors):
        return "executor", executors[0]
    return None


def _timed_out(ev: dict, why: list[str]) -> tuple[str, str]:
    """Return (error_code, failure_mode) for a job that was still running when the
    scheduler's deadline passed. Reads `live` (collector.live_signals); the first
    matching branch wins.

        the driver never ran     image_pull, pod_unschedulable (the existing types), or
                                 timeout_unknown/driver_not_started
        a commit is going on     hang_stuck_commit. First of the hangs: during a commit
                                 no task runs and executors may already be released, so
                                 it would otherwise look like the two below
        no executor              hang_no_executors: the driver waits for executors that
                                 are Pending, unschedulable or were never created
        a stage does not move    hang_stuck_stage: tasks are running and none finished
                                 for REMEDIATOR_HANG_IDLE_S
        otherwise                timeout_unknown: still finishing tasks (slow, not
                                 hung), a driver doing nothing a stage shows, or no
                                 live evidence at all
    """
    live = ev["live"]
    ex, stages, commit = live.get("executors") or {}, live.get("active_stages") or [], \
        live.get("commit") or {}
    idle, limit = live.get("idle_s"), config.HANG_IDLE_S
    driver = ev.get("driver") or {}
    why.append(f"the scheduler's deadline passed after {live.get('elapsed_s')}s; the job was "
               f"still {live.get('state') or 'not started'}")

    # The driver itself never ran: the same causes as a job that failed to start.
    if driver.get("phase") != "Running":
        if driver.get("waiting_reason") in IMAGE_REASONS:
            why.append(f"driver pod {driver.get('pod_name')} is waiting: "
                       f"{driver['waiting_reason']}")
            return "image_pull", "driver_image"
        if driver.get("unschedulable"):
            why.append(f"driver pod {driver.get('pod_name')} is Pending, unschedulable: "
                       f"{driver['unschedulable']}")
            return "pod_unschedulable", "driver_pending"
        waits = driver.get("waiting_reason")
        why.append(f"the driver never ran: pod phase {driver.get('phase') or 'none (no pod)'}"
                   f"{', waiting: ' + waits if waits else ''}")
        return "timeout_unknown", "driver_not_started"

    busy = sum(s.get("tasks_active") or 0 for s in stages)
    if commit.get("open"):
        why.append("the driver log ends inside a commit: one was started and nothing after "
                   "it says it finished or was given up; it may or may not have happened")
        return "hang_stuck_commit", commit.get("kind") or "table_commit"
    if (live.get("write_running") and not busy and (live.get("stages_complete") or 0) > 0
            and idle is not None and idle >= limit):
        why.append(f"a query that writes is running, {live['stages_complete']} stage(s) "
                   f"completed, no task is running and none finished for {idle:.0f}s: the "
                   f"driver is past the tasks and has not finished the write")
        return "hang_stuck_commit", "write_after_tasks"

    # Executors killed by the kernel over and over while the job keeps running: Spark
    # replaces each one and retries the task (a high task.maxFailures and executor failure
    # limit keep it from giving up), so the job never fails and never finishes. The cause is
    # the one of a failed job whose executor was OOMKilled, and so is the lever. Whether the
    # memory is Python's is known only from the plan, which a running job's History
    # Server entry may not have yet; with no Python operator in it the type is jvm_overhead.
    killed = [e for e in ev.get("oom_killed") or []
              if e.get("reason") == "OOMKilled" or not _evicted(e)]
    if len(killed) >= KILL_LOOP_PODS:
        why.append(f"{len(killed)} executor pods OOMKilled (exit 137) and the job is still "
                   f"running: it replaces them and retries, and is killed again")
        failed = max((s.get("tasks_failed") or 0 for s in stages), default=0)
        if failed:
            why.append(f"{failed} failed task attempt(s) in the active stage")
        if (ev.get("history") or {}).get("sql_has_python"):
            why.append("Python operator in the SQL plan")
            return "python_mem", "container_sigkill"
        why.append("no Python operator is known in the SQL plan")
        return "jvm_overhead", "container_sigkill"

    # No executor is running, and something is waiting for one.
    if not ex.get("running") and not ex.get("registered") and not busy:
        pending, pods = ex.get("pending") or 0, ex.get("pods") or 0
        waiting = pending or stages or (not pods and ex.get("requested")
                                        and not ex.get("dynamic"))
        if waiting:
            pend = [e for e in ev["executors"] if e.get("phase") == "Pending"]
            why.append(f"no executor is running: {ex.get('requested')} requested, "
                       f"{pods} pod(s), {pending} Pending")
            if pend and all(e.get("waiting_reason") in IMAGE_REASONS for e in pend):
                why.append(f"executor pod {pend[0]['pod_name']} is waiting: "
                           f"{pend[0]['waiting_reason']}")
                return "hang_no_executors", "executor_image"
            stuck = next((e for e in pend if e.get("unschedulable")), None)
            if stuck:
                why.append(f"executor pod {stuck['pod_name']} is unschedulable: "
                           f"{stuck['unschedulable']}")
                return "hang_no_executors", "unschedulable"
            if pend:
                return "hang_no_executors", "pending"
            quota = next((e["message"] for e in ev["log"].get("exceptions") or []
                          if "exceeded quota" in e["message"]), None)
            if quota:
                why.append(f"pod creation refused: {quota[quota.index('exceeded quota'):][:240]}")
                return "quota_exceeded", "executor"
            return "hang_no_executors", "none_created"

    if busy and idle is not None:
        s = max(stages, key=lambda x: x.get("tasks_active") or 0)
        total, done = s.get("num_tasks") or 0, s.get("tasks_complete") or 0
        median = s.get("median_done_s")
        shape = (f"stage {s.get('stage_id')}.{s.get('attempt_id')}: {done} of {total} tasks "
                 f"done, {s.get('tasks_active')} running, the longest for "
                 f"{s.get('longest_task_s')}s"
                 + (f" (finished ones took a median {median}s)" if median is not None else ""))
        if idle >= limit:
            why.append(f"{shape}; no task finished for {idle:.0f}s (limit {limit}s)")
            # Nearly done and held by a few tasks (skew, or one task stuck on a node or
            # a connection), or not getting anywhere at all.
            return "hang_stuck_stage", ("straggler" if total and done >= STRAGGLER_DONE * total
                                        else "no_progress")
        why.append(f"{shape}; a task finished {idle:.0f}s ago: slow, not hung. The deadline "
                   f"or the job's resources are too small for it")
        return "timeout_unknown", "still_progressing"

    if live.get("ui") is None:
        why.append("neither the driver's REST API nor the History Server answered: what "
                   "the job was doing is not known")
        return "timeout_unknown", "no_live_evidence"
    why.append(f"{ex.get('running')} executor(s) running, no stage is active and no commit "
               f"is logged: the driver is busy or waiting outside any stage")
    return "timeout_unknown", "driver_idle"


def _plan_has(ops: list[str], needle: str) -> bool:
    """Return True if any plan operator contains the needle."""
    return any(needle in op for op in ops)


def _says_java_heap(log: dict) -> bool:
    """Return True if the log carries the JVM's own words for a full heap, in an exception
    message ('Java heap space', 'GC overhead limit exceeded'). A condition name such as
    AGGREGATE_OUT_OF_MEMORY does not say heap or native memory."""
    return bool(log.get("gc_overhead")) or any(
        "Java heap space" in (e.get("message") or "") for e in log.get("exceptions") or [])


def _heap_mode(stages: list[dict], ops: list[str], log: dict) -> str:
    """Return the failure_mode within error_code 'heap'.

    The lever is the same for every mode here; this is for aggregation only.
    """
    if log.get("gc_overhead"):
        return "gc_overhead"
    spill = max((s["spill"] or 0) for s in stages) if stages else 0
    if _plan_has(ops, "BroadcastExchange") and spill == 0:
        return "broadcast_exchange"
    if spill > 0:
        return "shuffle_spill"
    return "generic_heap"


def _task_heap_mb(cfg: dict) -> float:
    """Return the heap one task of the failed run had: executor memory / executor cores."""
    memory = _mib(cfg.get("executor_memory")) or 1024           # Spark's default is 1g
    try:
        cores = max(int(cfg.get("executor_cores") or 1), 1)
    except (TypeError, ValueError):
        cores = 1
    return memory / cores


def _wide_rows(s: dict) -> bool:
    """True if the stage's heaviest partition is heavy because its rows are wide, not
    many: its bytes per record are SKEW_RATIO times the other partitions'. A collect_list
    of a hot key arrives as one row; however the keys are spread, that row stays whole."""
    top, rest = s.get("read_max_bytes") or 0, s.get("read_rest_bytes") or 0
    if not top or not rest:
        return False
    width = top / max(s.get("read_max_records") or 0, 1)
    width_rest = rest / max(s.get("read_rest_records") or 0, 1)
    return width >= SKEW_RATIO * width_rest


UNREAD_BLOCK_HEAP_MB = 512      # a driver heap this small or smaller
# executor pods killed (137) in a job that is still running, to call it a kill loop
KILL_LOOP_PODS = 3


def _unread_block(log: dict) -> bool:
    """True when an exception of the log says `unread block data`."""
    return any("unread block data" in (e.get("message") or "")
               for e in log.get("exceptions") or [])


def _skewed_stage(stages: list[dict], cfg: dict) -> tuple[dict, str, str] | None:
    """Return (stage, failure_mode, why) for the first failed stage whose shuffle
    partitions are the problem, or None. Hot keys take more heap before more partitions.

    Partitions exist where a shuffle is read, so only such a stage is looked at; the
    scan side of an aggregate has no partitions to split. All sizes are bytes, never
    task times: see collector.task_read_spread.

    partitions_too_few   every partition is too big. The stage's shuffle input
                         (collector.unread_shuffle_bytes) divided by its partitions is
                         at least OVERSIZE_RATIO of the heap one task has. This is read
                         from what the earlier stages wrote, because the tasks that die
                         usually report nothing of their own.
    skew_hot_key         one partition is too big. It read at least SKEW_RATIO times the
                         bytes of the median other partition, and the stage spilled
                         (uneven partitions that fit in memory fail for another reason).

    Neither holds when the heaviest partition's rows are wide rather than many
    (_wide_rows): more partitions would not move it, so it is left to the heap branch.

    Evidence stored before the byte spread was collected has only task times; for it the
    old test stands (spill, and the slowest task at least SKEW_RATIO times the median).
    """
    for s in stages:
        if "read_max_bytes" not in s:
            mx, md = s.get("task_max_ms") or 0, s.get("task_median_ms") or 0
            if (s.get("spill") or 0) > 0 and md and mx >= SKEW_RATIO * md:
                return s, "skew_hot_key", f"task max {mx}ms is {mx / md:.0f}x the median {md}ms"
            continue
        if _wide_rows(s):
            continue
        waiting, parts = s.get("shuffle_input") or 0, s.get("num_tasks") or 0
        heap = _task_heap_mb(cfg) * 2**20
        if waiting and parts and waiting / parts >= OVERSIZE_RATIO * heap:
            each = waiting / parts
            return s, "partitions_too_few", (
                f"has {parts} partition(s) for {waiting / 2**20:.0f}MB of shuffle input: "
                f"{each / 2**20:.0f}MB each, {each / heap:.0%} of the "
                f"{heap / 2**20:.0f}MB heap a task has")
        top, rest = s.get("read_max_bytes") or 0, s.get("read_rest_bytes") or 0
        if (s.get("spill") or 0) > 0 and rest and top >= SKEW_RATIO * rest:
            return s, "skew_hot_key", (
                f"heaviest partition read {top / 2**20:.0f}MB, {top / rest:.0f}x "
                f"the median {rest / 2**20:.0f}MB of the other {s.get('read_tasks', 0) - 1}")
    return None


def _error_content(log: dict) -> tuple[str | None, str | None]:
    """Return the error class and text to record for a failure.

    They are the collector's, except for a log parsed before the collector looked for
    the exception the driver died with: there py4j's wrapper ("An error occurred while
    calling o71.append.") may have been taken as the error. It carries no content; the
    Java exception it wraps is the next one in the log.
    """
    cls, text = log.get("error_class"), log.get("error_text")
    if cls and cls.endswith("Py4JJavaError") and "failing_exception" not in log:
        excs = log.get("exceptions") or []
        at = next((i for i in range(len(excs) - 1, -1, -1)
                   if excs[i]["class"].endswith("Py4JJavaError")), None)
        if at is not None and at + 1 < len(excs):
            return excs[at + 1]["class"], excs[at + 1]["message"]
    return cls, text


def classify(ev: dict) -> dict:
    """Classify collected signals. The first matching branch wins.

    Args:
        ev: the dict returned by collector.collect().

    Returns:
        error_code, failure_mode, evidence lines, error class and text.
    """
    log, hist, cfg = ev["log"], ev["history"], ev["config"]
    stages, ops = hist["failed_stages"], hist["sql_ops"]
    # A pod evicted under node pressure can also exit 137, with no OOMKilled reason.
    # That kill is the node's doing, not this container's limit.
    killed = [e for e in ev["oom_killed"] if e.get("reason") == "OOMKilled" or not _evicted(e)]
    oom_killed = bool(killed)
    exec_jvm_oom = bool(ev["jvm_oom_exit"]) or log["exit52"]
    jvm_oom = exec_jvm_oom or log["jvm_oom"]
    # The error content is the first evidence line, so it survives a wrong branch.
    why: list[str] = []
    error_class, error_text = _error_content(log)
    task = ev.get("task") or {}
    if not error_class and task.get("message"):
        # The driver output shows no exception: the task's own is the error content.
        # A task runner's error has a message and no class.
        error_class, error_text = task.get("exception"), task["message"]
    if error_class or error_text:
        why.append(f"{error_class or 'error'}: {(error_text or '')[:200]}")

    def out(code: str, mode: str | None) -> dict:
        return {"error_code": code, "failure_mode": mode, "evidence": why,
                "error_class": error_class, "error_text": error_text}

    # The scheduler ended the attempt while the job was still running. Nothing below
    # applies: those branches read how a job died.
    if ev.get("signal") == "timeout" and ev.get("live"):
        error_class, error_text = "timeout", (
            f"the scheduler's deadline passed after {ev['live'].get('elapsed_s')}s while "
            f"the job was still {ev['live'].get('state') or 'not started'}")
        why.clear()
        return out(*_timed_out(ev, why))

    # The task's own deadline ended it while spark-submit ran (evidence from a task log only)
    if task and _deadline(task) and "progress" in ev:
        return out(*_task_deadline(ev, why))

    # 0) The scheduler task says why it ended (evidence from a task log only).
    if task:
        hit = _task_failure(task, why)
        if hit:
            return out(*hit)

    # 1) RLIMIT_AS hit first. The process survives and only raises.
    if log["python_memory_error"]:
        why.append("MemoryError in the driver log (RLIMIT_AS)")
        if cfg["conf"].get("spark.executor.pyspark.memory"):
            why.append(f"pyspark.memory={cfg['conf']['spark.executor.pyspark.memory']}")
        return out("python_mem", "rlimit_memoryerror")

    # 2) The kernel killed the driver's container (137). That ends the job whatever the
    #    executors were doing, and it leaves no exception in the log. The memory was
    #    outside the driver's heap (a heap that is too small throws OutOfMemoryError
    #    instead), so the lever is driver.memoryOverhead. A driver evicted under node
    #    pressure also exits 137; that is the node's doing and is left to pod_evicted.
    driver = ev.get("driver") or {}
    if (driver.get("reason") == "OOMKilled"
            or (driver.get("exit_code") == 137 and not _evicted(driver))):
        why.append(f"driver pod {driver.get('pod_name')} OOMKilled (exit 137)")
        why.append(f"driver memory={cfg.get('driver_memory')} · memoryOverhead="
                   + (cfg.get("driver_overhead")
                      or f"{default_driver_overhead(cfg)} (Spark's default)"))
        return out("driver", "container_sigkill")

    # 3) The kernel killed an executor's container (137), so the memory was outside the
    #    JVM heap.
    #    An OOMKilled executor reports no peaks, so the plan decides Python or not.
    if oom_killed:
        why.append(f"{len(killed)} executor pods OOMKilled (exit 137)")
        if hist["sql_has_python"]:
            why.append("Python operator in the failed SQL plan")
            return out("python_mem", "container_sigkill")
        why.append("no Python operator in the failed SQL plan")
        if cfg.get("executor_overhead"):
            why.append(f"memoryOverhead={cfg['executor_overhead']}")
        return out("jvm_overhead", "container_sigkill")

    # 4) Driver-side failure: the lever is driver.memory, not executor.memory.
    if log["broadcast_build"]:
        why.append("driver log: broadcast build failed")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "broadcast_build")
    if log["max_result_size"]:
        why.append("driver log: spark.driver.maxResultSize exceeded")
        return out("driver", "max_result_size")

    # 5) An OOM with no executor exit 52 means the driver's heap.
    if jvm_oom and not exec_jvm_oom:
        why.append("OutOfMemoryError with no executor exit 52: the driver heap")
        why.append(f"driver memory={cfg.get('driver_memory')}")
        return out("driver", "driver_heap")

    # 5b) `IllegalStateException: unread block data` while the driver reads a task result is
    #     the driver heap running out inside the result getter thread when the heap is as
    #     small as this (config_validation: every such case in the small-driver families was
    #     fixed by more driver heap, none by anything else). On a larger heap, or with
    #     another message, the same text is as often a serializer or version mismatch that
    #     memory does not touch, so it stays unknown.
    if (_unread_block(log) and not exec_jvm_oom
            and 0 < _mib(cfg.get("driver_memory")) <= UNREAD_BLOCK_HEAP_MB):
        why.append("driver log: unread block data while reading a task result")
        why.append(f"driver memory={cfg.get('driver_memory')} (at most "
                   f"{UNREAD_BLOCK_HEAP_MB}m: read as the heap running out)")
        return out("driver", "result_unread_block")

    # 6) Executor JVM OOM (52). Exit 52 covers every OutOfMemoryError
    #   , so heap and off-heap are told apart by content.
    if exec_jvm_oom:
        why.append("executor exit 52 (JVM OutOfMemoryError)")
        if log.get("offheap_alloc"):
            why.append("off-heap allocation failed, not the heap (Arrow/netty direct memory)")
            # With a batch cap above the heap, raising memory just fails on the next batch.
            if hist["sql_has_python"]:
                why.append("Python operator in the failed SQL plan")
                why.append("arrow.maxBytesPerBatch="
                           f"{cfg['conf'].get('spark.sql.execution.arrow.maxBytesPerBatch')}"
                           f" · executor memory={cfg.get('executor_memory')}")
                return out("python_mem", "arrow_alloc")
            why.append("no Python operator: no verified off-heap lever")
            return out("heap", "offheap_alloc")
        for s in stages:
            # A stage with shuffle input waiting is not a read of the source, even if
            # its one task died before reporting what it read.
            if s["num_tasks"] == 1 and not s["shuffle_read"] and not s.get("shuffle_input"):
                why.append(f"failed stage {s['stage_id']}.{s['attempt_id']} has one task "
                           f"and no shuffle read")
                # An unsplittable file looks the same, so confirm JDBC from the plan.
                jdbc = next((op for op in ops if "JDBCRelation" in op), None)
                if jdbc:
                    why.append(f"plan: {jdbc}")
                    return out("jdbc_partition", "jdbc_unpartitioned")
                why.append("no JDBC scan in the plan: no verified lever")
                return out("unknown", "unsplit_source")
        # A few partitions hold most of the rows. More heap only helps until the hot
        # partition grows again, so the lever is the partition count. Checked after the
        # single-task read: one task has no spread to measure.
        hit = _skewed_stage(stages, cfg)
        if hit:
            s, mode, spread = hit
            why.append(f"failed stage {s['stage_id']}.{s['attempt_id']} {spread} · spill "
                       f"{(s['spill'] or 0) / 2**20:.0f}MB")
            why.append("shuffle.partitions="
                       f"{cfg['conf'].get('spark.sql.shuffle.partitions', 'unset')}"
                       f" · executor memory={cfg.get('executor_memory')}")
            return out("skew_partition", mode)
        if stages:
            s = max(stages, key=lambda x: x["shuffle_read"] or 0)
            why.append(f"failed stage {s['stage_id']} shuffle read "
                       f"{(s['shuffle_read'] or 0) / 2**20:.0f}MB · spill "
                       f"{(s['spill'] or 0) / 2**20:.0f}MB")
        why.append(f"executor memory={cfg.get('executor_memory')}")
        return out("heap", _heap_mode(stages, ops, log))

    # ---- From here on nothing is a memory failure. Every branch below must stay after
    # the memory branches: a dying executor also leaves connection resets, lost files
    # and fetch failures in the log.

    # 7) The job never started: nothing ran, so there is no other signal to weigh.
    hit = _never_started(ev, lambda p: p.get("waiting_reason") in IMAGE_REASONS)
    if hit:
        why.append(f"{hit[0]} pod {hit[1]['pod_name']} is waiting: {hit[1]['waiting_reason']}")
        return out("image_pull", f"{hit[0]}_image")
    hit = _never_started(ev, lambda p: bool(p.get("unschedulable")))
    if hit:
        why.append(f"{hit[0]} pod {hit[1]['pod_name']} is Pending, unschedulable: "
                   f"{hit[1]['unschedulable']}")
        return out("pod_unschedulable", f"{hit[0]}_pending")
    # By name, from the exception the driver died with; from every exception in the log
    # only when the log does not show one (patterns.terminal).
    chain = patterns.terminal(log)
    found = patterns.find(log, chain)
    quota = next((t for t in [ev.get("error_message") or "",
                              *(e["message"] for e in log.get("exceptions") or [])]
                  if "exceeded quota" in t), None)
    if quota:
        why.append(f"pod creation refused: {quota[quota.index('exceeded quota'):][:240]}")
        return out("quota_exceeded",
                   "submission" if "exceeded quota" in (ev.get("error_message") or "")
                   else "executor")

    def named(*codes: str) -> dict | None:
        for code in codes:
            if code in found:
                mode, text = found[code]
                why.append(f"matched {code}/{mode}: {text}")
                return out(code, mode)
        return None

    # 8) Deterministic causes first: if the build or the data is wrong, a transient
    #    error seen in the same log does not make a re-run worth it.
    #    commit_state_unknown is here for a different reason: the commit may have
    #    happened, so a re-run could write the data twice.
    res = named("dependency_missing", "data_format", "source_missing", "commit_state_unknown")
    if res:
        return res
    # A memory setting below Spark's minimum: the condition's own text names the setting.
    res = named("heap", "driver")
    if res and res["failure_mode"] == "oom_condition" and not _says_java_heap(log):
        # An error condition that only says "out of memory" (aggregation, pointer array,
        # state store) is as often native or container memory as the JVM heap. Raising
        # executor.memory fits only the heap, and only the JVM's own words ("Java heap
        # space", "GC overhead limit exceeded") say so; a container kill (137) is read
        # above. Without them the cause is not known, so a person looks.
        why.append("the condition names an out-of-memory but not whether it is the JVM "
                   "heap: no 'Java heap space'/'GC overhead limit exceeded' in the log, "
                   "no executor exit 52 and no container kill")
        return out("unknown", "oom_condition_unspecified")
    if res:
        return res

    # 9) A pod was evicted or preempted. After the deterministic causes (an evicted
    #    executor is replaced; it rarely is why the job failed) and before the log
    #    patterns it causes itself (fetch failures, heartbeat timeouts, resets).
    gone = [p for p in [ev.get("driver") or {}, *ev["executors"]] if _evicted(p)]
    if gone:
        p = gone[0]
        why.append(f"{len(gone)} pod(s) evicted or preempted; {p['pod_name']}: "
                   f"{p.get('pod_reason') or p.get('disruption')}"
                   f"{' - ' + p['pod_message'] if p.get('pod_message') else ''}")
        return out("pod_evicted", "driver_evicted" if p.get("role") == "driver"
                   else "executor_evicted")

    # 10) Transient causes named by an exception.
    res = named("commit_conflict", "s3_slowdown", "auth_expired", "auth_rejected",
                "permission_denied", "catalog_unavailable")
    if res:
        return res

    # 11) Non-memory failures with a setting to move. FetchFailed and heartbeat timeouts
    #     are also logged as consequences of an OOM (see above).
    for flag, code, mode in (
        ("kryo_buffer", "serializer_buffer", "kryo_buffer_overflow"),
        ("broadcast_timeout", "broadcast_timeout", "broadcast_wait"),
        ("no_space", "disk_space", "local_disk_full"),
        ("s3_pool", "s3_throttle", "connection_pool_exhausted"),
        # A fetch failure is a transfer problem only when the transfer failed; a block
        # that is gone (its executor died, its disk is gone) is not helped by more
        # fetch retries. A lost executor or node alone does not say the old process is
        # gone, nor that waiting longer would have helped: only a heartbeat timeout does.
        ("fetch_failed", "shuffle_fetch", "fetch_failed"),
        ("heartbeat_timeout", "executor_lost", "heartbeat_timeout"),
        # the node is gone from the cluster's view; the old process may still be writing
        ("node_lost", "node_lost", "released_on_lost_node"),
    ):
        if flag == "fetch_failed" and not _transfer_failed(log):
            why.append("a fetch failure without a failed transfer: more fetch retries "
                       "would not bring the block back")
            continue
        if log.get(flag):
            why.append(f"driver log signal: {flag}")
            return out(code, mode)

    # 12) A bare network error. Last of the retry kinds: when a fetch failure or a
    #     heartbeat timeout is also there, the reset is their echo.
    res = named("network_transient", "hdfs_safemode", "connection_lost", "host_unreachable")
    if res:
        return res

    # 13) No resource signal but an error class or known exception: config cannot fix it.
    #     Every exception is extracted, so this must stay last or it catches broadcast OOM.
    if log.get("non_resource_class") or log.get("non_resource_exception"):
        mode = log.get("non_resource_class") or log.get("non_resource_exception")
        why.append("no resource signal: not OOMKilled, exit 52, MemoryError, disk or broadcast")
        return out("non_resource", mode)

    # 14) The driver failed with no executors at all.
    if (ev.get("driver") or {}).get("exit_code") not in (0, None) and not ev["executors"]:
        why.append("the driver failed with no executors")
        return out("driver", "driver_only")

    # No branch matched. Keep the error content: this row is a human's work queue.
    why.append("no signal matched any rule")
    for e in (log.get("exceptions") or [])[:5]:
        why.append(f"exception {e['class']}: {e['message'][:160]}")
    return out("unknown", None)


_TRANSFER_WORDS = ("Failed to connect to", "Connection reset by peer", "Connection refused",
                   "Connection closed", "Failed to send RPC")


def _transfer_failed(log: dict) -> bool:
    """True when a fetch failure's exception says the transfer itself failed."""
    return any(w in (e.get("message") or "") for e in (log.get("exceptions") or [])
               for w in _TRANSFER_WORDS)


def _mib(v) -> int:
    """Spark memory setting ('640m', '1g', '512') -> MiB; a bare number is MiB. 0 if unreadable."""
    t = str(v or "").strip().lower()
    mult = {"k": 1 / 1024, "m": 1, "g": 1024, "t": 1024 * 1024}
    try:
        return int(float(t[:-1]) * mult[t[-1]]) if t[-1:] in mult else int(float(t))
    except ValueError:
        return 0


def default_driver_overhead(cfg: dict) -> str:
    """Return the memoryOverhead Spark gives a driver that sets none, as '<n>m'.

    max(minMemoryOverhead, factor x driver memory): the floor is 384MiB; the factor is
    0.1, or 0.4 on Kubernetes for a non-JVM (Python, R) application, unless the job sets
    one. Without it a rule would take "unset" for "below every step" and could suggest
    less than the driver already had.
    """
    conf = cfg.get("conf") or {}
    factor = (conf.get("spark.driver.memoryOverheadFactor")
              or conf.get("spark.kubernetes.memoryOverheadFactor"))
    try:
        factor = float(factor)
    except (TypeError, ValueError):
        factor = 0.4 if cfg.get("app_type") in ("Python", "R") else 0.1
    floor = _mib(conf.get("spark.driver.minMemoryOverhead")) or 384
    memory = _mib(cfg.get("driver_memory")) or 1024            # Spark's default is 1g
    return f"{max(floor, int(memory * factor))}m"


def default_value(path: str, cfg: dict) -> str | None:
    """Return the value Spark applies to a rule's target_path the job did not set, if
    this job type knows it: the driver's and the executor's memoryOverhead."""
    if path == "driver.memoryOverhead":
        return default_driver_overhead(cfg)
    if path == "executor.memoryOverhead":
        from remediator.jobtypes.spark import capacity      # capacity imports this module
        memory = capacity._spark_mib(cfg.get("executor_memory")
                                     or (cfg.get("conf") or {}).get("spark.executor.memory"))
        return f"{capacity.default_overhead_mb(cfg, memory or 1024)}m"
    return None


def current_value(path: str, cfg: dict):
    """Return the failed run's current value for a rule's target_path.

    Args:
        path: 'executor.memory', 'conf.<key>' or 'env.<key>'.
        cfg: the config snapshot from the SparkApplication CR.
    """
    if path.startswith("conf."):
        return cfg["conf"].get(path[len("conf."):])
    if path.startswith("env."):
        return cfg["env"].get(path[len("env."):])
    section, key = path.split(".", 1)
    return cfg.get(f"{section}_{'overhead' if key == 'memoryOverhead' else key}")
