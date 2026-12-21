"""Fixtures shared by the tests. Postgres fixtures require REMEDIATOR_TEST_DSN.

tests/fixtures/<job>.json   collector output for one failed run of each
                            failure-reproduction job (JOBS), in the shape
                            jobtypes/spark/collector.collect() returns
tests/fixtures/few_partitions.json
                            the same for faults/jobs/few_partitions.py, captured on the
                            cluster after the byte measures were added to the collector
                            (the JOBS fixtures predate them); used by
                            test_few_partitions.py only
tests/fixtures/<type>.json  the same shape for the failure types detected by name
                            (NAMED). These were not captured from a cluster: each was
                            built by running collector.collect() over hand-written pod
                            objects and driver log text, the log following the cited
                            source's message format
tests/fixtures/iceberg_commit_conflict.json
                            one writer of faults/jobs/iceberg_commit_conflict.py that lost
                            its commit. The `log` part is collector.parse_log() over a
                            real driver log (iceberg_commit_conflict.driver.log, kept
                            next to it): three writers were run at once with
                            spark-submit (Spark 4.1.4, Iceberg 1.12.0, JDBC catalog on a
                            Postgres) in Docker, not on the cluster, so the paths in the
                            message are file: paths. The CR, pod and config parts are
                            hand-built from the job's rendered manifest
tests/fixtures/rules.json   error_types.retryable and remediation_rules, a copy of
                            infra/sql/02-ops-seed.sql in the shape rules.load() returns
"""
import copy
import json
import pathlib
import uuid
from contextlib import closing
from functools import partial

import pytest

from tests.fakeairflow import DAG, TASK, FakeAirflow
from tests.postgres import DSN, MIGRATIONS, q, run_sql

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
JOBS = ("udf_oom_killed", "udf_pyspark_memory", "jdbc_single_partition",
        "skew_agg", "partitions_8", "ansi_error", "driver_broadcast")
# fixture -> (error_code, failure_mode, the rule's action)
NAMED = {
    "commit_conflict": ("commit_conflict", "commit_failed", "retry_after"),
    "commit_state_unknown": ("commit_state_unknown", "commit_state_unknown", "escalate"),
    "s3_slowdown": ("s3_slowdown", "throttled_503", "retry_after"),
    "auth_expired": ("auth_expired", "storage_token_expired", "retry"),
    "catalog_unavailable": ("catalog_unavailable", "rest_io", "retry"),
    "network_connection_refused": ("network_transient", "connection_refused", "retry"),
    "path_not_found": ("source_missing", "path_not_found", "escalate"),
    "schema_mismatch": ("data_format", "schema_mismatch", "escalate"),
    "class_not_found": ("dependency_missing", "class_not_found", "escalate"),
    "python_module_not_found": ("dependency_missing", "python_import", "escalate"),
    "image_pull_backoff": ("image_pull", "driver_image", "escalate"),
    "driver_unschedulable": ("pod_unschedulable", "driver_pending", "escalate"),
    "quota_exceeded": ("quota_exceeded", "submission", "retry_after"),
    "executor_evicted": ("pod_evicted", "executor_evicted", "retry_after"),
}


def _load(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text())


@pytest.fixture
def evidence():
    """Return a loader: evidence('skew_agg') -> a fresh copy of that job's evidence."""
    return lambda job: copy.deepcopy(_load(job))


@pytest.fixture
def healthy(evidence):
    """Evidence with every failure signal cleared, to build variants from."""
    ev = evidence("ansi_error")
    log = ev["log"]
    log.update(error_classes=[], error_class=None, error_text=None, exceptions=[],
               non_resource_class=None, non_resource_exception=None, first_error="")
    ev["history"].update(failed_stages=[], sql_ops=[], sql_has_python=False)
    return ev


@pytest.fixture(scope="session")
def ruleset():
    """Return (retryable, rules) lookup by error_code, as rules.load() would."""
    data = _load("rules")

    def lookup(error_code: str):
        return (data["retryable"].get(error_code),
                [r for r in data["rules"] if r["error_code"] == error_code])
    return lookup


# ---------------------------------------------------------------- the flow without a database

import datetime  # noqa: E402
import urllib.request  # noqa: E402

REAL_URLOPEN = urllib.request.urlopen     # before no_live_jev replaces it

from remediator import config, core, jev, jobtypes, ledger, rules  # noqa: E402
from remediator.jobtypes.spark import JOB_TYPE as SPARK  # noqa: E402


@pytest.fixture(autouse=True)
def no_live_jev(monkeypatch):
    """No test may reach Jev: the key is removed, and a client can only be a fake that
    a test passes in."""
    monkeypatch.delenv("JEV_API_KEY", raising=False)
    monkeypatch.delenv("REMEDIATOR_ADVICE_API_KEY", raising=False)
    monkeypatch.setattr(config, "ADVICE", "off")         # whatever .env says
    monkeypatch.setattr(jev.urllib.request, "urlopen",
                        lambda *a, **k: pytest.fail("a test tried to call Jev over the network"))


@pytest.fixture(autouse=True)
def rerun_unknown_allowed(monkeypatch):
    """The flows here test the mechanics of a re-run, on jobs nobody declared. The shipped
    default holds such a job (test_rerun_safety.py, test_safe_defaults.py), so these tests
    opt in to the old behaviour."""
    monkeypatch.setattr(config, "RERUN_UNKNOWN", "allow")


def _ts(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


class FakeLedger:
    """An in-memory stand-in for ledger.py with the same semantics: identity by external
    ids, one decision per failure, outcomes, overrides and their step-downs, candidates,
    judgments, declared outputs and incident grouping. The SQL itself is covered by
    test_ledger_db.py."""

    Ids = ledger.Ids
    unit_of = staticmethod(ledger.unit_of)

    def __init__(self, provenance=None, rules=None):
        self.rules, self.stepdowns = {r["rule_id"]: r for r in rules or []}, []
        self.jobs, self.job_runs, self.attempts = {}, {}, {}
        self.failures, self.decisions, self.outcomes = [], [], {}
        self.overrides, self.candidates, self.judgments = [], [], []
        self.oom_retries = {}
        self.outputs, self.incidents, self.checks = {}, [], {}
        self.policy = {"policy_id": 1, "mode": "shadow", "t_reject": None, "t_accept": None}
        self.provenance = provenance or {}
        self.clock = 0
        self.pauses = []

    def connect(self):
        return self

    def close(self):
        pass

    def rollback(self):
        pass

    def verification_for(self, conn, ids, run):
        return None

    def oom_retry_of(self, conn, ids):
        return self.oom_retries.get(ids.job_run_id)

    # --- identity and attempts
    def ensure_run(self, conn, run):
        if not run.identified:
            raise ValueError("a run without an external run id has no identity")
        job_id = self.jobs.setdefault(
            (run.scheduler, run.workflow_id, run.task_id or run.job), len(self.jobs) + 1)
        return ledger.Ids(job_id, self.job_runs.setdefault(
            (job_id, run.run_key, run.map_index), len(self.job_runs) + 1))

    def _attempt(self, ids, run):
        return self.attempts.setdefault(
            (ids.job_run_id, run.attempt, run.generation),
            {"run": run, "decision_id": None, "settings": None, "state": None, "unit": {},
             "core_hours": None})

    def attempt_of(self, job, run_key, n):
        """Test helper: the attempt row of a job label, run key and try number."""
        return next(a for a in self.attempts.values()
                    if (a["run"].job, a["run"].run_key, a["run"].attempt) == (job, run_key, n))

    def begin_attempt(self, conn, ids, run, settings):
        a = self._attempt(ids, run)
        if a["decision_id"] is None:
            taken = {x["decision_id"] for x in self.attempts.values()}
            waiting = [d for d in self.decisions
                       if d["ids"].job_run_id == ids.job_run_id
                       and d["run"].generation == run.generation
                       and d["run"].attempt < run.attempt and d["action"] != "escalate"
                       and d["decision_id"] not in taken]
            if waiting:
                a["decision_id"] = max(
                    waiting, key=lambda d: (d["run"].attempt, d["decision_id"]))["decision_id"]
        if a["settings"] is None:
            a["settings"] = dict(settings or {})
        a["state"] = a["state"] or "SUBMITTED"
        return a["decision_id"]

    def _observe(self, decision_id, status):
        if decision_id and self.outcomes.get(decision_id) == "pending":
            self.outcomes[decision_id] = status

    def finish_attempt(self, conn, ids, run, unit, state, duration_s=None, core_hours=None,
                       settings=None):
        a = self._attempt(ids, run)
        if a["settings"] is None and settings is not None:
            a["settings"] = dict(settings)
        a["unit"].update({k: v for k, v in (unit or {}).items() if v is not None})
        a["state"] = state
        if core_hours is not None:
            a["core_hours"] = core_hours
        if state == "COMPLETED":
            self._observe(a["decision_id"], "succeeded")

    # --- failures
    def store_failure(self, conn, ev, cls, sug, run=None, ids=None, details=None,
                      job_type="spark", signals=None, classifier_ver=None):
        unit = ledger.unit_of(ev)
        a = None
        if ids:
            a = self._attempt(ids, run)
            a["unit"].update(name=ev["app_name"], uid=unit[2])
            a["state"] = ev["state"]
        f = next((f for f in self.failures if f["unit"] == unit), None)
        if f is None:
            self.clock += 1
            f = {"failure_id": len(self.failures) + 1, "unit": unit, "app_name": ev["app_name"],
                 "run": run, "ids": ids, "failed_at": _ts(ev.get("failed_at")),
                 "collected": self.clock, "signals": signals or [],
                 "classifier_ver": classifier_ver,
                 "resource_key": (ev.get("resource") or {}).get("key"), **cls, **sug}
            self.failures.append(f)
        elif ids and f["run"] is None:
            f.update(run=run, ids=ids)
        if a and a["decision_id"]:
            d = self.decisions[a["decision_id"] - 1]
            same = (d["error_code"], d["failure_mode"]) == (cls["error_code"], cls["failure_mode"])
            self._observe(a["decision_id"], "failed_same" if same else "failed_other")
        return f["failure_id"]

    def _of_run(self, ids, run, attempt):
        return [f for f in self.failures if f["ids"] and f["ids"].job_run_id == ids.job_run_id
                and f["run"].generation == run.generation and f["run"].attempt == attempt]

    def attempt_has_failure(self, conn, ids, run):
        return bool(self._of_run(ids, run, run.attempt))

    def previous_attempt(self, conn, ids, run):
        for f in reversed(self._of_run(ids, run, run.attempt - 1)):
            return {"error_code": f["error_code"], "suggest_path": f.get("suggest_path"),
                    "suggest_to": f.get("suggest_to"), "failure_id": f["failure_id"]}
        return None

    def asis_retries(self, conn, ids, run):
        return sum(1 for d in self.decisions
                   if d["ids"].job_run_id == ids.job_run_id
                   and d["run"].generation == run.generation and d["run"].attempt < run.attempt
                   and d["action"] in ("retry", "retry_after"))

    # --- overrides
    def _in_effect(self, ids):
        """The override row in effect per setting: this run's, else the latest verified."""
        best = {}
        for o in self.overrides:
            own = o["job_run_id"] == ids.job_run_id
            if o["job_id"] != ids.job_id or not (own or o["succeeded_at"]):
                continue
            rank = (own, o["succeeded_at"] or 0)
            if o["target_path"] not in best or rank > best[o["target_path"]][0]:
                best[o["target_path"]] = (rank, o)
        return [o for _, o in best.values()]

    def read_overrides(self, conn, ids):
        out = []
        for o in self._in_effect(ids):
            f = self.failures[o["from_failure_id"] - 1]
            rule = self.rules.get(f.get("rule_id"))
            if rule and rule.get("target_path") != o["target_path"]:
                rule = None
            out.append({**o, "own": o["job_run_id"] == ids.job_run_id,
                        "expired": bool(o["expires_at"] and o["expires_at"] <= core._now()),
                        "error_code": f["error_code"], "rule": rule})
        return out

    @staticmethod
    def _expiry():
        days = core.config.OVERRIDE_TTL_DAYS
        return core._now() + datetime.timedelta(days=days) if days > 0 else None

    def mark_overrides_succeeded(self, conn, ids):
        self.clock += 1
        hit = [o for o in self.overrides
               if (o["job_id"], o["job_run_id"]) == (ids.job_id, ids.job_run_id)
               and not o["succeeded_at"]
               and self.decisions[o["decision_id"] - 1]["decided_by"] == "rule"]
        for o in hit:
            o.update(succeeded_at=self.clock, successes=0, held=False,
                     expires_at=self._expiry())
        return len(hit)

    def tally_run(self, conn, ids, settings, succeeded):
        for o in self._in_effect(ledger.Ids(ids.job_id, None)):
            if o["job_run_id"] != ids.job_run_id and settings.get(o["target_path"]) == o["value"]:
                o["successes"] = o["successes"] + 1 if succeeded else 0

    def kept(self, job, path):
        """Test helper: the kept override of a job label and setting, or None."""
        job_ids = {d["ids"].job_id for d in self.decisions if d["run"].job == job}
        rows = [o for o in self.overrides if o["job_id"] in job_ids
                and o["target_path"] == path and o["succeeded_at"]]
        return max(rows, key=lambda o: o["succeeded_at"], default=None)

    def stepdown_of(self, conn, ids):
        sd = next((s for s in self.stepdowns if s["job_run_id"] == ids.job_run_id), None)
        return dict(sd) if sd else None

    def begin_stepdown(self, conn, ids, run, o, to_value, cause):
        if not self.stepdown_of(conn, ids):
            self.stepdowns.append({
                "stepdown_id": len(self.stepdowns) + 1, "override_id": o["override_id"],
                "job_id": ids.job_id, "job_run_id": ids.job_run_id, "try_number": run.attempt,
                "target_path": o["target_path"], "from_value": o["value"], "to_value": to_value,
                "original_value": o["original_value"], "cause": cause,
                "rule_id": o["rule"]["rule_id"], "error_code": o["error_code"],
                "outcome": "pending", "failure_id": None})
        return self.stepdown_of(conn, ids)

    def end_stepdown(self, conn, stepdown_id, outcome, failure_id=None):
        sd = self.stepdowns[stepdown_id - 1]
        if sd["outcome"] != "pending":
            return False
        sd.update(outcome=outcome, failure_id=failure_id)
        o = next((o for o in self.overrides if o["override_id"] == sd["override_id"]), None)
        if o is None:
            return True
        self.clock += 1
        if outcome != "succeeded":
            o.update(held=True, successes=0, expires_at=self._expiry())
        elif sd["to_value"] == sd["original_value"]:
            self.overrides = [x for x in self.overrides
                              if not (x["job_id"] == o["job_id"] and x["succeeded_at"]
                                      and x["target_path"] == o["target_path"])]
        else:
            o.update(value=sd["to_value"], succeeded_at=self.clock, successes=0, held=False,
                     expires_at=self._expiry())
        return True

    # --- candidates, judgments, policy
    def store_candidates(self, conn, failure_id, cands):
        have = {c["candidate_key"] for c in self.candidates if c["failure_id"] == failure_id}
        for c in cands:
            if c["candidate_key"] not in have:
                self.candidates.append({**c, "failure_id": failure_id,
                                        "candidate_id": len(self.candidates) + 1})
        return [dict(c) for c in sorted(self.candidates, key=lambda c: c["position"])
                if c["failure_id"] == failure_id]

    def _judgment(self, candidate_id, judge, version, prompt):
        return next((j for j in self.judgments
                     if (j["candidate_id"], j["judge"], j["judge_version"], j["prompt_version"])
                     == (candidate_id, judge, version, prompt)), None)

    def get_judgment(self, conn, candidate_id, judge, judge_version, prompt_version):
        j = self._judgment(candidate_id, judge, judge_version, prompt_version)
        return {"status": j["status"], "score": j["score"]} if j else None

    def store_judgment(self, conn, candidate_id, j):
        if not self._judgment(candidate_id, j["judge"], j["judge_version"], j["prompt_version"]):
            self.judgments.append({**j, "candidate_id": candidate_id})

    def active_policy(self, conn, error_code, judge="jev"):
        return self.policy if judge == "jev" else getattr(self, "policies", {}).get(judge)

    def error_provenance(self, conn, error_code):
        return self.provenance.get(error_code)

    def history_counts(self, conn, job_id, error_code, as_of, days=30, env=None):
        out, seen = {}, set()
        for d in self.decisions:
            status = self.outcomes[d["decision_id"]]
            key = (d["action"], status, d["ids"].job_run_id)
            if (d["ids"].job_id == job_id and d["error_code"] == error_code
                    and status in ledger.RESULTS and key not in seen):
                seen.add(key)
                out.setdefault(d["action"], {}).setdefault(status, 0)
                out[d["action"]][status] += 1
        return out

    def precedents(self, conn, job_id, job_run_id, error_code, candidate, as_of, days=30,
                   env=None, *, verified_only=False):
        rows = []
        for d in self.decisions:
            status = self.outcomes[d["decision_id"]]
            c = next((c for c in self.candidates if c["candidate_id"] == d["candidate_id"]), None)
            if c and status in ledger.RESULTS:
                rows.append((d["ids"].job_id, d["ids"].job_run_id, d["error_code"], d["action"],
                             c.get("target_path"), c.get("to_value"), c.get("delay_s"), status))
        return ledger.count_precedents(rows, job_id, job_run_id, error_code, candidate)

    # --- decisions
    def get_decision(self, conn, failure_id):
        d = next((d for d in self.decisions if d["failure_id"] == failure_id), None)
        if not d:
            return None
        c = next((c for c in self.candidates if c["candidate_id"] == d["candidate_id"]), {})
        member = [i["incident_id"] for i in self.incidents if failure_id in i["members"]]
        return {"decision_id": d["decision_id"], "action": d["action"], "reason": d["reason"],
                "error_code": d["error_code"], "decided_by": d["decided_by"], "mode": d["mode"],
                "target_path": c.get("target_path"), "to_value": c.get("to_value"),
                "delay_s": c.get("delay_s"), "incident_id": max(member, default=None),
                "advice": d.get("advice")}

    def decide(self, conn, failure_id, d):
        if any(x["failure_id"] == failure_id for x in self.decisions):
            return self.get_decision(conn, failure_id), False
        f = self.failures[failure_id - 1]
        if d.get("oom_retry"):
            path, old, new, attempt = d["oom_retry"]
            if f["ids"].job_run_id in self.oom_retries:
                d = {**d, "action": "escalate", "override": None, "oom_retry": None,
                     "candidate_id": None,
                     "reason": "the one memory retry of this run is already used"}
            else:
                self.oom_retries[f["ids"].job_run_id] = {
                    "try_number": attempt, "target_path": path, "from_value": old,
                    "to_value": new}
        row = {"decision_id": len(self.decisions) + 1, "failure_id": failure_id,
               "run": f["run"], "ids": f["ids"], "decided_by": d.get("decided_by", "rule"),
               "mode": d.get("mode", "shadow"), "policy_id": d.get("policy_id"),
               "candidate_id": d.get("candidate_id"), "suggestion_id": d.get("suggestion_id"),
               **{k: d.get(k) for k in ("action", "reason", "error_code", "failure_mode",
                                        "classifier_ver", "env", "rerun_safe",
                                        "rerun_refused", "rerun_evidence", "advice")},
               "original_value": d.get("original")}
        self.decisions.append(row)
        self.outcomes[row["decision_id"]] = "not_run" if d["action"] == "escalate" else "pending"
        if d.get("override"):
            path, value = d["override"]
            ids = f["ids"]
            self.overrides = [o for o in self.overrides
                              if (o["job_id"], o["job_run_id"], o["target_path"])
                              != (ids.job_id, ids.job_run_id, path)]
            self.override_seq = getattr(self, "override_seq", 0) + 1
            self.overrides.append({"override_id": self.override_seq, "job_id": ids.job_id,
                                   "job_run_id": ids.job_run_id,
                                   "target_path": path, "value": value,
                                   "from_failure_id": failure_id,
                                   "original_value": d.get("original"), "successes": 0,
                                   "held": False, "expires_at": None,
                                   "decision_id": row["decision_id"], "succeeded_at": None})
        if d.get("stepdown"):
            self.end_stepdown(conn, d["stepdown"][0], d["stepdown"][1], failure_id)
        f.update(decision=d["action"], decision_reason=d["reason"])
        if d.get("usage"):
            a = self._attempt(f["ids"], f["run"])
            a["state"], _, a["core_hours"] = d["usage"]
        return self.get_decision(conn, failure_id), True

    # --- declared outputs and incidents
    def declare(self, run, dataset, rerun_safe="unknown", commit_check=None,
                write_evidence="on"):
        """Test helper: declare that the job of `run` writes `dataset`."""
        job_id = self.ensure_run(self, run).job_id
        self.outputs.setdefault(job_id, {})[dataset] = rerun_safe
        self.checks[(job_id, dataset)] = (commit_check, write_evidence)

    def job_outputs(self, conn, job_id, at):
        return [{"kind": "iceberg_table", "identifier": d, "rerun_safe": safe,
                 "external_writes": "none",
                 "commit_check": self.checks.get((job_id, d), (None, "on"))[0],
                 "write_evidence": self.checks.get((job_id, d), (None, "on"))[1]}
                for d, safe in sorted(self.outputs.get(job_id, {}).items())]

    def rerun_safety(self, conn, job_id, at):
        vals = list(self.outputs.get(job_id, {}).values())
        safe = ("no" if "no" in vals
                else "yes" if vals and all(v == "yes" for v in vals) else "unknown")
        return {"declared": bool(vals), "rerun_safe": safe}

    def now(self, conn):
        return core._now()

    # --- pauses and budgets (the SQL is covered by test_governor_db.py). Every decision
    # here counts as made within the last hour.
    def add_pause(self, conn, scope, target, reason, by, expires_s=None, source="manual"):
        target = "" if scope == "global" else target
        p = next((p for p in self.pauses if (p["scope"], p["target"]) == (scope, target)), None)
        if p:
            return p, False
        p = {"pause_id": len(self.pauses) + 1, "scope": scope, "target": target,
             "reason": reason, "paused_by": by, "source": source, "expires_at": None}
        self.pauses.append(p)
        return p, True

    def govern_snapshot(self, conn, workflow_id, error_code, env, trip_window_s):
        reruns = [d for d in self.decisions if d["action"] != "escalate" and d["mode"] != "observe"]
        in_dag = [d for d in reruns if d["run"].workflow_id == workflow_id]
        adjusts = [(c["target_path"], c["from_value"], c["to_value"]) for d in reruns
                   if d["action"] == "adjust"
                   for c in self.candidates if c["candidate_id"] == d["candidate_id"]]
        return {"pauses": [p for p in self.pauses if p["scope"] == "global"
                           or (p["scope"], p["target"]) in (("dag", workflow_id),
                                                            ("error_type", error_code))],
                "reruns": {"global_hour": len(reruns), "global_day": len(reruns),
                           "dag_hour": len(in_dag), "dag_day": len(in_dag)},
                "adjusts": adjusts,
                "failing_jobs": len({f["ids"].job_id for f in self.failures if f["ids"]})}

    def recurrences(self, conn, failure_id, as_of, window_s):
        f = self.failures[failure_id - 1]
        window = datetime.timedelta(seconds=window_s)
        return len({o["ids"].job_run_id for o in self.failures
                    if o["ids"] and o["ids"].job_id == f["ids"].job_id
                    and o["ids"].job_run_id != f["ids"].job_run_id
                    and o["error_code"] == f["error_code"]
                    and o["resource_key"] == f["resource_key"]
                    and f["failed_at"] - window < o["failed_at"] <= f["failed_at"]})

    def escalate_incident(self, conn, incident_id, failure_id):
        inc = self.incidents[incident_id - 1]
        first = "escalated_by" not in inc
        inc.setdefault("escalated_by", failure_id)
        return first

    def group_by_resource(self, conn, failure_id, as_of, window_s, by_job=False):
        f = self.failures[failure_id - 1]
        key = f"job:{f['ids'].job_id}" if by_job else f["resource_key"]
        out = {"resource_key": key, "others": 0, "incident_id": None,
               "members": 0, "confidence": None, "alert": False}
        if not key:
            return out
        window = datetime.timedelta(seconds=window_s)
        same = ((lambda o: o["ids"] and o["ids"].job_id == f["ids"].job_id
                 and o["resource_key"] is None) if by_job else
                (lambda o: o["resource_key"] == key and o["unit"][0] == f["unit"][0]))
        earlier = [o for o in self.failures
                   if o is not f and o["error_code"] == f["error_code"] and same(o)
                   and f["failed_at"] - window < o["failed_at"] <= f["failed_at"]]
        out["others"] = len(earlier)
        if not earlier:
            return out
        ids = {o["failure_id"] for o in earlier}
        inc = next((i for i in self.incidents if i.get("resource_key") == key
                    and i["error_code"] == f["error_code"] and ids & i["members"]), None)
        if inc is None:
            inc = {"incident_id": len(self.incidents) + 1, "members": set(), "alerted": True,
                   "status": "suspected", "resource_key": key,
                   "error_code": f["error_code"]}
            self.incidents.append(inc)
        inc["members"] |= ids | {failure_id}
        inc["confidence"] = round(1 - 1 / len(inc["members"]), 3)
        out.update(incident_id=inc["incident_id"], members=len(inc["members"]),
                   confidence=inc["confidence"])
        return out

    def group_commit_conflict(self, conn, failure_id, as_of, window_s):
        f = self.failures[failure_id - 1]
        mine = self.outputs.get(f["ids"].job_id, {})
        out = {"declared": bool(mine), "others": 0, "writers": 0, "incident_id": None,
               "members": 0, "confidence": None, "alert": False}
        if f["error_code"] != "commit_conflict":
            return out
        window = datetime.timedelta(seconds=window_s)
        earlier = [o for o in self.failures
                   if o is not f and o["ids"] and o["ids"].job_id != f["ids"].job_id
                   and o["error_code"] == "commit_conflict"
                   and set(mine) & set(self.outputs.get(o["ids"].job_id, {}))
                   and f["failed_at"] - window < o["failed_at"] <= f["failed_at"]]
        if not earlier:
            return out
        ids = [o["failure_id"] for o in earlier] + [failure_id]
        inc = next((i for i in self.incidents if set(ids) & i["members"]), None)
        if inc is None:
            inc = {"incident_id": len(self.incidents) + 1, "members": set(), "alerted": False,
                   "status": "suspected", "error_code": "commit_conflict"}
            self.incidents.append(inc)
        inc["members"] |= set(ids)
        first, inc["alerted"] = not inc["alerted"], True
        inc["confidence"] = round(1 - 1 / len(inc["members"]), 3)
        out.update(others=len(earlier), writers=len({o["ids"].job_id for o in earlier}),
                   incident_id=inc["incident_id"], members=len(inc["members"]),
                   confidence=inc["confidence"], alert=first)
        return out


class FixtureJobType:
    """Spark's classification and levers, with evidence served from the fixtures.

    script: attempt number -> fixture name for a failed attempt, or None for success.
    Each attempt's evidence gets the settings it was submitted with merged in, the way
    a real resubmission would show them in the next CR.
    """

    name = "spark"
    classifier_version = "test"
    classify = staticmethod(SPARK.classify)
    current_value = staticmethod(SPARK.current_value)
    default_value = staticmethod(SPARK.default_value)
    usage = staticmethod(SPARK.usage)
    signals = staticmethod(SPARK.signals)
    ranges = staticmethod(SPARK.ranges)
    nothing_written = staticmethod(SPARK.nothing_written)
    written = staticmethod(SPARK.written)
    commit_facts = staticmethod(SPARK.commit_facts)
    memory_oom = staticmethod(SPARK.memory_oom)
    memory_setting = staticmethod(SPARK.memory_setting)

    def __init__(self, evidence, script, blocked=None, failed_at=None, mutate=None):
        self.evidence, self.script, self.submitted = evidence, script, {}
        self._blocked, self.failed_at, self.mutate = blocked, failed_at, mutate
        self.signals_seen, self.stopped = {}, []

    def unit_name(self, run):
        where = f"{run.workflow_id}." if run.workflow_id else ""
        return f"{where}{run.job}-{run.run_key}-t{run.attempt}"

    def submit(self, run, settings):
        self.submitted[self.unit_name(run)] = dict(settings)

    def find(self, run, strict=False):
        name = self.unit_name(run)
        return name if name in self.submitted else None

    def collect(self, app_name, signal=None, strict=False):
        attempt = int(app_name.rsplit("-t", 1)[1])
        fixture = self.script[attempt]
        ev = self.evidence(fixture or "ansi_error")
        ev.update(app_name=app_name, run_id=app_name, state="FAILED" if fixture else "COMPLETED")
        self.signals_seen[attempt] = signal
        if (ev.get("unit") or {}).get("uid"):    # one unit per attempt, as on a cluster
            ev["unit"] = {**ev["unit"], "uid": f"{ev['unit']['uid']}/{app_name}"}
        if self.failed_at:
            ev["failed_at"] = self.failed_at
        cfg = ev["config"]
        for path, value in self.submitted[app_name].items():
            kind, _, key = path.partition(".")
            if kind in ("conf", "env"):
                cfg[kind][key] = value
            else:
                cfg[f"{kind}_{'overhead' if key == 'memoryOverhead' else key}"] = value
        if self.mutate:
            self.mutate(ev)
        return ev

    def stop(self, app_name):
        """A unit whose evidence has a `live` part was still running: stop it once."""
        if app_name not in self.submitted or app_name in self.stopped:
            return False
        attempt = int(app_name.rsplit("-t", 1)[1])
        if "live" not in self.evidence(self.script[attempt] or "ansi_error"):
            return False
        self.stopped.append(app_name)
        del self.submitted[app_name]            # a deleted unit is no longer found
        return True

    def blocked(self, cfg, path, value):
        return self._blocked(path, value) if self._blocked else None

    def store_details(self, cur, failure_id, ev):
        pass


class FakeJev:
    """A Jev client that answers from a script and keeps every state it was sent.

    answers: a score, a jev.Answer, an exception to raise, or a function of the state
    returning one of those.
    """

    model = "jev-fake"

    def __init__(self, answers=0.7):
        self.answers, self.states = answers, []

    def score(self, state):
        self.states.append(copy.deepcopy(state))
        a = self.answers(state) if callable(self.answers) else self.answers
        if isinstance(a, Exception):
            raise a
        return a if isinstance(a, jev.Answer) else jev.Answer(jev.OK, a, 180, 300, 1)


@pytest.fixture
def world(monkeypatch, evidence, ruleset):
    """Wire core to a FakeLedger and a FixtureJobType; return a function that plays a run."""
    data = _load("rules")
    fake = FakeLedger(provenance=data["provenance"], rules=data["rules"])
    monkeypatch.setattr(core, "ledger", fake)
    monkeypatch.setattr(config, "GRAPH", "off")      # the graph needs the real ledger
    monkeypatch.setattr(rules, "load", lambda conn, code: ruleset(code))
    state = {"ledger": fake, "log": []}

    def play(job, run_key, script, blocked=None, jev=None, failed_at=None, mutate=None,
             signals=None, llm=None, **identity):
        """Run attempts as a scheduler adapter would until success or a stop.

        signals: attempt number -> the signal that attempt is judged with ('timeout'),
        for attempts the scheduler ended itself. After each judgment the adapter stops
        a unit that is still running.

        Returns:
            (job type, list of settings each attempt was submitted with, last Decision
            or None if the run succeeded).
        """
        jt = FixtureJobType(evidence, script, blocked, failed_at, mutate)
        monkeypatch.setattr(jobtypes, "get", lambda name: jt)
        submitted, decision = [], None
        for attempt in sorted(script):
            run = core.RunIdentity(job, run_key, attempt, **{"scheduler": "test", **identity})
            settings = core.overrides_for(run, log=state["log"].append)
            jt.submit(run, settings)
            submitted.append(settings)
            ok = script[attempt] is None
            core.record_attempt(run, settings, ok, log=state["log"].append)
            if ok:
                return jt, submitted, None
            decision = core.judge(run, log=state["log"].append, jev_client=jev, llm_client=llm,
                                  signal=(signals or {}).get(attempt))
            core.stop_unit(run, log=state["log"].append)
            if not decision.retry:
                break
        return jt, submitted, decision
    state["play"] = play
    return state


class HookServer:
    """A local HTTP server that records every POST it gets and answers with `status`."""

    def __init__(self):
        import http.server
        import threading
        outer = self
        self.requests, self.status = [], 200

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):                                    # noqa: N802
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.requests.append({"path": self.path, "headers": dict(self.headers),
                                       "body": body})
                self.send_response(outer.status)
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=lambda: self.server.serve_forever(0.01), daemon=True).start()

    def json(self, i=-1):
        return json.loads(self.requests[i]["body"])

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def hook(monkeypatch):
    """A fake HTTP endpoint for the Slack and webhook notifiers (the guard that stops a
    test from reaching Jev is lifted for it: the notifiers use the same urllib)."""
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)
    server = HookServer()
    yield server
    server.close()


# ---------------------------------------------------------------- optional Postgres flows

@pytest.fixture
def pg_schema():
    return f"t_{uuid.uuid4().hex[:12]}"


@pytest.fixture
def base(pg_schema):
    """A disposable schema with just the initial tables for migration tests."""
    if not DSN:
        pytest.skip("REMEDIATOR_TEST_DSN is not set")
    import psycopg2

    with closing(psycopg2.connect(DSN)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {pg_schema}")
            cur.execute(f"SET search_path TO {pg_schema}")
        try:
            run_sql(conn, "01-ops-schema.sql")
            yield conn
        finally:
            conn.rollback()
            with conn, conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA {pg_schema} CASCADE")


@pytest.fixture
def conn(base):
    """A migrated and seeded ledger in the test's schema."""
    run_sql(base, *MIGRATIONS, "02-ops-seed.sql")
    return base


@pytest.fixture
def db(conn, pg_schema, monkeypatch, evidence):
    """Run core and its independent connections against the same isolated ledger."""
    import psycopg2

    opened = []

    def connect():
        client = psycopg2.connect(DSN, options=f"-c search_path={pg_schema}")
        opened.append(client)
        return client

    monkeypatch.setattr(ledger, "connect", connect)
    log = []

    def play(job, run_key, script, jev=None, failed_at=None, mutate=None, **identity):
        jt = FixtureJobType(evidence, script, failed_at=failed_at, mutate=mutate)
        monkeypatch.setattr(jobtypes, "get", lambda name: jt)
        submitted, decision = [], None
        for attempt in sorted(script):
            run = core.RunIdentity(job, run_key, attempt, **{"scheduler": "test", **identity})
            settings = core.overrides_for(run, log=log.append)
            jt.submit(run, settings)
            submitted.append(settings)
            ok = script[attempt] is None
            core.record_attempt(run, settings, ok, log=log.append)
            if ok:
                return submitted, None
            decision = core.judge(run, log=log.append, jev_client=jev)
            if not decision.retry:
                break
        return submitted, decision

    try:
        yield {"play": play, "q": partial(q, conn), "log": log, "conn": conn,
               "opened": opened, "schema": pg_schema}
    finally:
        for client in opened:
            if not client.closed:
                client.close()


@pytest.fixture
def airflow(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", REAL_URLOPEN)   # the guard is for Jev
    fake = FakeAirflow()
    monkeypatch.setattr(config, "AIRFLOW_API_URL", fake.url)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_URL", fake.url)
    monkeypatch.setenv("REMEDIATOR_AIRFLOW_API_TOKEN", "t")
    from remediator.jobtypes import airflow_api
    airflow_api._token.clear()
    yield fake
    fake.close()


@pytest.fixture
def reviewed(db, monkeypatch):
    monkeypatch.setattr(config, "SCHEDULER", "airflow:test")
    ledger.sync_outputs(db["conn"], [
        dict(scheduler="airflow:test", workflow_id=DAG, task_id=TASK, external_writes="none",
             outputs=[dict(kind="path", identifier="local/out", rerun_safe="yes")])])


@pytest.fixture
def strict(monkeypatch):
    """REMEDIATOR_STRICT=on: a failure the remediator cannot decide about is held, not left
    to Airflow's retries."""
    from remediator import config
    monkeypatch.setattr(config, "STRICT", True)
