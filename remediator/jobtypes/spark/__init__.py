"""The Spark job type: SparkApplications run by the kubeflow spark-operator.

    collector.py    signals from the CR, pods, driver log and History Server
    classifier.py   signals -> error_code / failure_mode
    patterns.py     failure signatures told apart by exception or error-condition name
    capacity.py     would the changed setting still fit on a node
    signals.py      evidence -> facts under keys from a fixed vocabulary
"""
from __future__ import annotations

import hashlib

from remediator.jobtypes.spark import collector, classifier, capacity, signals  # noqa: I001


class SparkJobType:
    """JobType implementation for Spark on Kubernetes. See jobtypes.JobType."""

    name = "spark"
    # Stored with every classification. Bump it when a classifier branch changes what
    # an existing failure would be labelled.
    classifier_version = "3"

    def unit_name(self, run) -> str:
        """Build the SparkApplication name prefix for one attempt.

        The operator appends eight random characters to it. A scheduler's own labels do
        not reach the driver pod, so attempts are told apart by this prefix instead. The
        token covers the whole identity of the run, so the same job name in two DAGs,
        two map indexes or two deployments never share a prefix.
        """
        ident = "\x1f".join((run.scheduler, run.workflow_id, run.task_id or run.job,
                             run.run_key or "", str(run.map_index), str(run.generation)))
        token = hashlib.sha1(ident.encode()).hexdigest()[:8]
        return f"{run.job.replace('_', '-')}-{token}-t{run.attempt}"

    def find(self, run) -> str | None:
        """Return the most recent SparkApplication submitted for this attempt."""
        prefix = self.unit_name(run)
        data = collector.kubectl_json("-n", collector.NAMESPACE, "get", "sparkapplications")
        cands = [i for i in data.get("items", [])
                 if i["metadata"]["name"].startswith(prefix)]
        if not cands:
            return None
        cands.sort(key=lambda i: i["metadata"].get("creationTimestamp", ""))
        return cands[-1]["metadata"]["name"]

    def collect(self, app_name: str) -> dict:
        return collector.collect(app_name)

    def classify(self, ev: dict) -> dict:
        return classifier.classify(ev)

    def signals(self, ev: dict, cls: dict) -> list[tuple[str, str, str | None, str]]:
        return signals.extract(ev)

    def ranges(self, ev: dict, cls: dict) -> dict:
        return signals.coarse(ev)

    def current_value(self, path: str, cfg: dict):
        return classifier.current_value(path, cfg)

    def default_value(self, path: str, cfg: dict):
        return classifier.default_value(path, cfg)

    def blocked(self, cfg: dict, path: str, value: str) -> str | None:
        """Refuse a value whose executor could not fit on any node, even an empty one."""
        capacity_mb = capacity.exceeds_node(cfg, path, value)
        if capacity_mb:
            return (f"{path}={value} exceeds the largest node's capacity "
                    f"({capacity_mb}MiB): the pod would stay Pending forever")
        return None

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
        """Return the names of every SparkApplication currently in state FAILED."""
        data = collector.kubectl_json("-n", collector.NAMESPACE, "get", "sparkapplications")
        return [i["metadata"]["name"] for i in data.get("items", [])
                if (i.get("status", {}).get("applicationState", {}) or {}).get("state") == "FAILED"]


JOB_TYPE = SparkJobType()
