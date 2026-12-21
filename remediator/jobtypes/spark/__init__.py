"""The Spark job type. Where a failed job's evidence is read is chosen by
REMEDIATOR_SPARK_COLLECTOR; what is done with it is the same either way.

    collector.py    'kubernetes': signals from the SparkApplication CR, pods, driver
                    log and History Server (spark-operator); also the labels an attempt
                    is submitted with and found by, and the cleanup of what it leaves
    airflow_log.py  'airflow_log', 'airflow_api': signals from the Airflow task log of a
                    spark-submit run inside a task (no Kubernetes, no History Server),
                    read from the log directory or over Airflow's REST API
    classifier.py   signals -> error_code / failure_mode
    patterns.py     failure signatures told apart by exception or error-condition name
    capacity.py     would the changed setting still fit on a node
    signals.py      evidence -> facts under keys from a fixed vocabulary
"""
from __future__ import annotations

from remediator import config
from remediator.jobtypes.spark import (airflow_log, capacity, classifier,  # noqa: I001
                                       collector, signals)

# airflow_api is airflow_log with the task log read over Airflow's REST API (tasklog.py)
COLLECTORS = {"kubernetes": collector, "airflow_log": airflow_log, "airflow_api": airflow_log}


def source():
    """Return the collector module REMEDIATOR_SPARK_COLLECTOR names.

    Raises:
        ValueError: if it names none.
    """
    try:
        return COLLECTORS[config.SPARK_COLLECTOR]
    except KeyError:
        raise ValueError(f"REMEDIATOR_SPARK_COLLECTOR='{config.SPARK_COLLECTOR}': "
                         f"must be one of {', '.join(COLLECTORS)}") from None


MEMORY_OOM = frozenset({
    ("heap", "generic_heap"), ("heap", "shuffle_spill"), ("heap", "broadcast_exchange"),
    ("heap", "gc_overhead"), ("heap", "offheap_alloc"), ("driver", "driver_heap"),
    ("driver", "container_sigkill"), ("python_mem", "rlimit_memoryerror"),
    ("python_mem", "arrow_alloc"), ("python_mem", "container_sigkill"),
    ("jvm_overhead", "container_sigkill")})
MEMORY_SETTINGS = frozenset({
    "executor.memory", "driver.memory", "executor.memoryOverhead", "driver.memoryOverhead",
    "conf.spark.executor.pyspark.memory"})


class SparkJobType:
    """JobType implementation for Spark. See jobtypes.JobType."""

    name = "spark"
    # Stored with every classification. Bump it when a classifier branch changes what
    # an existing failure would be labelled.
    classifier_version = "4"

    def unit_name(self, run) -> str:
        """Build the SparkApplication name prefix for one attempt.

        The operator appends eight random characters to it. The token covers the whole
        identity of the run, so the same job name in two DAGs, two map indexes or two
        deployments never share a prefix. It is the start of the run's label (labels),
        which is what the attempt is found by; the prefix finds a SparkApplication
        that was submitted without the labels.

        Under the airflow_log collector nothing is submitted by this name: it is the
        path of the attempt's task log.
        """
        if source() is airflow_log:
            return airflow_log.unit_name(run)
        token = self.labels(run)[collector.RUN_LABEL][:8]
        return f"{run.job.replace('_', '-')}-{token}-t{run.attempt}"

    def labels(self, run) -> dict:
        """Return the labels this attempt's SparkApplication and pods are submitted
        with: the job, a hash of the run's whole identity, and the attempt number."""
        return collector.run_labels(
            run.job, (run.scheduler, run.workflow_id, run.task_id or run.job,
                      run.run_key or "", str(run.map_index), str(run.generation)),
            run.attempt)

    def label_manifest(self, manifest: str, run) -> str:
        """Add this attempt's labels to its SparkApplication manifest (YAML text), so
        that find() selects it by label. Called by whoever submits the attempt."""
        return collector.label_manifest(manifest, self.labels(run))

    def find(self, run, strict: bool = False) -> str | None:
        """Return the unit this attempt left behind: the most recent SparkApplication
        submitted for it, or its task log. With `strict`, a cluster that could not be
        asked raises SourceUnavailable instead of answering None."""
        if source() is airflow_log:
            return airflow_log.find(run)
        return collector.find(self.unit_name(run), self.labels(run), strict)

    def units(self) -> list[dict]:
        """Describe what attempts left on the cluster; see collector.units. A task log
        is nothing this job type could delete."""
        return collector.units() if source() is collector else []

    def delete_unit(self, unit: dict, dry_run: bool = False) -> dict:
        """Delete one ended SparkApplication and its pods; see collector.delete_unit."""
        return collector.delete_unit(unit, dry_run)

    def collect(self, app_name: str, signal: str | None = None,
                strict: bool = False) -> dict:
        """Collect the unit's evidence. With a signal ('timeout') the attempt was ended
        by the scheduler; only the Kubernetes collector can then read the job while it
        is still running. A task log is read the same either way. With `strict`, a
        cluster that could not be asked raises SourceUnavailable."""
        if source() is collector:
            return collector.collect(app_name, signal=signal, strict=strict)
        return source().collect(app_name)

    def stop(self, app_name: str) -> bool:
        """Delete the SparkApplication if it has not ended; see collector.stop. Under a
        task-log collector there is no unit this job type could stop."""
        return collector.stop(app_name) if source() is collector else False

    def classify(self, ev: dict) -> dict:
        """Classify by the Spark branches; a task-log failure they leave `unknown` is read a
        second time as a plain task (an HTTP 429, a database that is down, a data check): the
        error types are shared, only the evidence differs."""
        cls = classifier.classify(ev)
        plain = ev.get("plain")
        if cls["error_code"] == "unknown" and plain and plain.get("failed"):
            from remediator.jobtypes import airflow_task
            alt = airflow_task.classify({"task": plain, "resource": ev.get("resource")})
            if alt["error_code"] != "unknown":
                return alt
        return cls

    def signals(self, ev: dict, cls: dict) -> list[tuple[str, str, str | None, str]]:
        return signals.extract(ev)

    def ranges(self, ev: dict, cls: dict) -> dict:
        return signals.coarse(ev)

    def current_value(self, path: str, cfg: dict):
        return classifier.current_value(path, cfg)

    def default_value(self, path: str, cfg: dict):
        return classifier.default_value(path, cfg)

    def memory_oom(self, cls: dict) -> bool:
        """True when the classification is of memory that ran out: a heap or process that
        said so, or a container killed for memory. A size limit or an unexplained exit is
        not (oom_retry.py)."""
        code, mode = cls.get("error_code"), cls.get("failure_mode")
        if code == "skew_partition":           # executor exit 52: an exhausted heap
            return True
        return (code, mode) in MEMORY_OOM

    def memory_setting(self, path: str) -> bool:
        return path in MEMORY_SETTINGS

    def blocked(self, cfg: dict, path: str, value: str) -> str | None:
        """Refuse a value whose executor could not fit on any node, even an empty one.
        Only the Kubernetes collector knows the nodes."""
        if source() is not collector:
            return airflow_log.blocked(cfg, path, value)
        capacity_mb = capacity.exceeds_node(cfg, path, value)
        if capacity_mb:
            return (f"{path}={value} exceeds the largest node's capacity "
                    f"({capacity_mb}MiB): the pod would stay Pending forever")
        return None

    def written(self, ev: dict, cls: dict) -> dict:
        """Say whether this attempt had reached its write, from the evidence only,
        whatever the error type.

        The driver is where a Spark job starts, so a driver that never ran wrote nothing:

            task log    the task runner never started the task body
            Kubernetes  the driver pod is still Pending (image pull, unschedulable), or
                        no driver pod and no Spark application exist at all (the submit
                        was refused, e.g. by a quota)

        A driver that ran is judged by what it ran (collector.write_evidence): no query
        that writes was started, or each one failed before its write stage. Everything
        else is "may have written": a write that started or finished, a job that was
        still running when it was read, a task log (it does not show what ran), or
        evidence that is missing.

        Returns:
            {verdict: 'none' (nothing was written), 'some' (a write finished) or 'maybe';
            code: the short reason, stored as decision.rerun_evidence; why: the sentence}.
        """
        def answer(verdict: str, code: str, why: str) -> dict:
            return {"verdict": verdict, "code": code, "why": why}

        task = ev.get("task")
        if task is not None:
            if task.get("not_started"):
                return answer("none", "not_started", "the task body never ran")
            writes = ev.get("writes")
            if (config.WRITE_EVIDENCE == "on" and isinstance(writes, dict)
                    and writes.get("code") in collector.WRITE_WHY):
                # the wrapper read the History Server after the run
                verdict = {"none": "none", "finished": "some"}.get(writes.get("state"), "maybe")
                return answer(verdict, writes["code"], collector.WRITE_WHY[writes["code"]])
            return answer("maybe", "no_evidence", "a task log does not show what the job wrote")
        driver = ev.get("driver")
        if driver is None and not ev.get("spark_app_id") and not ev.get("executors"):
            return answer("none", "not_started", "no driver pod was created")
        if driver and driver.get("phase") == "Pending" and driver.get("exit_code") is None:
            return answer("none", "not_started", "the driver pod never started")
        if ev.get("live"):
            return answer("maybe", "still_running", "the job was still running when it was read")
        if config.WRITE_EVIDENCE != "on":
            return answer("maybe", "evidence_off", "REMEDIATOR_WRITE_EVIDENCE is not 'on'")
        writes = ev.get("writes")
        if not writes or writes.get("code") not in collector.WRITE_WHY:
            return answer("maybe", "no_evidence", "what the attempt ran was not collected")
        verdict = {"none": "none", "finished": "some"}.get(writes.get("state"), "maybe")
        return answer(verdict, writes["code"], collector.WRITE_WHY[writes["code"]])

    def nothing_written(self, ev: dict, cls: dict) -> str | None:
        """Say why this attempt cannot have written anything, or None if it may have
        (written())."""
        w = self.written(ev, cls)
        return w["why"] if w["verdict"] == "none" else None

    def commit_facts(self, ev: dict) -> dict:
        """What identifies this attempt to an output's commit check."""
        return {"app_id": ev.get("spark_app_id") or ""}

    def usage(self, ev: dict) -> tuple[float | None, float | None]:
        """core_hours is executor cores times instances times the run's duration."""
        cfg = ev["config"]
        cores = (cfg.get("executor_cores") or 0) * (cfg.get("executor_instances") or 0)
        duration = ev.get("duration_s")
        core_hours = round(cores * duration / 3600, 6) if duration and cores else None
        return duration, core_hours

    def store_details(self, cur, failure_id: int, ev: dict) -> None:
        """Store per-executor exit reasons and the shape of each failed stage."""
        cur.executemany("""INSERT INTO failure_executors
            (failure_id, executor_id, pod_name, exit_code, reason,
             jvm_heap_peak, jvm_rss_peak, python_rss_peak)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
            [(failure_id, e["executor_id"], e["pod_name"], e["exit_code"], e["reason"],
              e.get("jvm_heap_peak"), e.get("jvm_rss_peak"), e.get("python_rss_peak"))
             for e in ev["executors"]])
        cur.executemany("""INSERT INTO failure_stages
            (failure_id, stage_id, attempt_id, num_tasks, shuffle_read, spill,
             task_max_ms, task_median_ms, failure_reason)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            [(failure_id, s["stage_id"], s["attempt_id"], s["num_tasks"], s["shuffle_read"],
              s["spill"], s["task_max_ms"], s["task_median_ms"], s["failure_reason"])
             for s in ev["history"]["failed_stages"]])

    def failed_units(self) -> list[str]:
        """Return the name of every unit the collector sees in a failed state."""
        return source().failed_units()


JOB_TYPE = SparkJobType()
