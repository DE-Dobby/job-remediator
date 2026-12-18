"""Loaders that turn public datasets into one shape: attempts of tasks, in time order.

Nothing here downloads anything. Every loader takes the path of data the user fetched
(docs/evaluation.md says where from) and returns a list of `Attempt`.

An attempt is one try of one task. `outcome` is 'success', 'failed' or 'killed' (ended by
the scheduler, not by a fault: speculative duplicates, cleanup). `text` is the error
content the attempt left, as the remediator would see it in a log; it is empty for traces
that carry no text (Philly, Google). `label` is the dataset's own label of the cause, if it
has one.
"""
from __future__ import annotations

import collections
import dataclasses
import datetime
import glob
import gzip
import json
import os
import re


@dataclasses.dataclass(slots=True)
class Attempt:
    dataset: str
    group: str                 # the unit a re-run belongs to: a task, a job
    n: int                     # attempt number inside the group, from 0
    start: float               # seconds, any epoch; only the order and gaps matter
    end: float
    outcome: str               # success | failed | killed
    machine: str | None = None
    text: str = ""
    label: str | None = None   # the dataset's cause label (Hadoop: injected fault)
    app: str | None = None     # the larger run it belongs to (Hadoop application, Philly job)
    meta: dict | None = None


# ------------------------------------------------------------------ Loghub Hadoop

_TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),(\d{3})")
_ATT = re.compile(r"(attempt_\d+_\d+_([mr])_(\d+)_(\d+))")
_TRANS = re.compile(r"(attempt_\S+) TaskAttempt Transitioned from (\w+) to (\w+)")
_DIAG = re.compile(r"Diagnostics report from (attempt_\S+): ?(.*)")
_NM = re.compile(r"TaskAttempt: \[(attempt_\S+)\] using containerId: \[(container_\S+) on NM: \[([^\]:]+)")
_LABEL_NAMES = {"Normal": "normal", "Machine down": "machine_down",
                "Network disconnection": "network_disconnection", "Disk full": "disk_full"}
# Diagnostics that only say the application master ended the attempt: not a fault
_BENIGN = ("Container killed by the ApplicationMaster",)
_ERR_LINE = re.compile(r"Exception|Error|ERROR|FATAL|lost\* node|Timed out", )


def _epoch(line: str) -> float | None:
    m = _TS.match(line)
    if not m:
        return None
    t = datetime.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
    return t.replace(tzinfo=datetime.timezone.utc).timestamp() + int(m.group(2)) / 1000


def hadoop_labels(path: str) -> dict[str, str]:
    """Read Loghub's abnormal_label.txt: {application id: label} with the label one of
    normal, machine_down, network_disconnection, disk_full."""
    out, cur = {}, None
    with open(os.path.join(path, "abnormal_label.txt"), encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line.endswith(":") and line[:-1] in _LABEL_NAMES:
                cur = _LABEL_NAMES[line[:-1]]
            elif line.startswith("+ application_") and cur:
                out[line[2:]] = cur
    return out


def hadoop(path: str) -> list[Attempt]:
    """Loghub Hadoop: the task attempts of every application, read from the application
    master's log (the `_000001` container), in time order.

    An attempt's outcome is the state it last transitioned to: SUCCEEDED, FAILED, or
    KILLED. A KILLED attempt counts as 'failed' only when its diagnostics name a fault
    (timed out, released on a lost node); an attempt the application master killed on
    purpose is 'killed' and is not a failure. Its text is its diagnostics plus the error
    lines of its own container's log, when that log is in the dataset.
    """
    labels = hadoop_labels(path)
    out: list[Attempt] = []
    for app, label in labels.items():
        d = os.path.join(path, app)
        am = sorted(glob.glob(os.path.join(d, "container_*_000001.log")))
        if not am:
            continue
        atts: dict[str, dict] = collections.defaultdict(
            lambda: {"state": None, "t0": None, "t1": None, "diag": [], "machine": None,
                     "container": None})
        with open(am[0], encoding="utf-8", errors="replace") as f:
            for line in f:
                ts = _epoch(line)
                m = _TRANS.search(line)
                if m:
                    a = atts[m.group(1)]
                    a["state"] = m.group(3)
                    if m.group(3) == "RUNNING":
                        a["t0"] = ts
                    a["t1"] = ts
                    continue
                m = _DIAG.search(line)
                if m:
                    atts[m.group(1)]["diag"].append(m.group(2).strip())
                    continue
                m = _NM.search(line)
                if m:
                    atts[m.group(1)]["machine"] = m.group(3)
                    atts[m.group(1)]["container"] = m.group(2)
        for aid, a in atts.items():
            m = _ATT.match(aid)
            if not m or a["t0"] is None:
                continue                      # never ran
            diag = [x for x in a["diag"] if x and x not in _BENIGN]
            state = a["state"]
            if state == "SUCCEEDED" or state == "SUCCESS_CONTAINER_CLEANUP":
                outcome = "success"
            elif state in ("FAILED", "FAIL_CONTAINER_CLEANUP", "FAIL_TASK_CLEANUP"):
                outcome = "failed"
            elif state in ("KILLED", "KILL_CONTAINER_CLEANUP", "KILL_TASK_CLEANUP"):
                outcome = "failed" if any("Timed out" in x or "lost* node" in x for x in diag) \
                    else "killed"
            else:
                continue                      # still running when the log ends
            text = "\n".join(diag)
            if outcome == "failed" and a["container"]:
                cf = os.path.join(d, a["container"] + ".log")
                if os.path.isfile(cf):
                    with open(cf, encoding="utf-8", errors="replace") as f:
                        text += "\n" + "\n".join(l.rstrip() for l in f if _ERR_LINE.search(l))
            out.append(Attempt("hadoop", f"{app}/{m.group(2)}_{m.group(3)}", int(m.group(4)),
                               a["t0"], a["t1"] or a["t0"], outcome, a["machine"], text,
                               label, app, {"diag": diag}))
    out.sort(key=lambda x: (x.end, x.group, x.n))
    return out


# ---------------------------------------------------------------------- Philly

def _philly_time(s: str | None) -> float | None:
    if not s or s == "None":
        return None
    return datetime.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=datetime.timezone.utc).timestamp()


def philly(path: str) -> list[Attempt]:
    """Microsoft Philly `cluster_job_log`: the scheduling attempts of every job.

    The trace has one status per job, not per attempt. An attempt that is followed by
    another one ended without finishing the job (it failed, was preempted or evicted):
    it is 'failed'. The last attempt takes the job's status: Pass -> 'success', Failed ->
    'failed', Killed -> 'killed' (a user's or the system's kill, not a fault). Attempts
    with no start or end time, and jobs with no attempt or still running, are skipped.
    There is no error text. `machine` is the first server of the attempt, `meta['gpus']`
    the number of GPUs it took.
    """
    p = path
    if os.path.isdir(p):
        p = next((c for c in (os.path.join(path, "cluster_job_log"),
                              os.path.join(path, "trace-data", "cluster_job_log"))
                  if os.path.isfile(c)), os.path.join(path, "cluster_job_log"))
    with open(p, encoding="utf-8") as f:
        jobs = json.load(f)
    out: list[Attempt] = []
    for j in jobs:
        atts = j.get("attempts") or []
        times = [(_philly_time(a.get("start_time")), _philly_time(a.get("end_time"))) for a in atts]
        if not atts or any(t[0] is None or t[1] is None for t in times):
            continue
        for i, (a, (t0, t1)) in enumerate(zip(atts, times)):
            last = i == len(atts) - 1
            outcome = ("success" if j["status"] == "Pass" else
                       "failed" if j["status"] == "Failed" else "killed") if last else "failed"
            detail = a.get("detail") or []
            out.append(Attempt("philly", j["jobid"], i, t0, t1, outcome,
                               detail[0].get("ip") if detail else None, "", None, j["jobid"],
                               {"gpus": sum(len(x.get("gpus") or []) for x in detail),
                                "vc": j.get("vc"), "user": j.get("user"),
                                "submitted": _philly_time(j.get("submitted_time"))}))
    out.sort(key=lambda x: (x.end, x.group, x.n))
    return out


# ---------------------------------------------------------------------- Google 2011

_G = {0: "SUBMIT", 1: "SCHEDULE", 2: "EVICT", 3: "FAIL", 4: "FINISH", 5: "KILL", 6: "LOST"}


def google(path: str, max_tasks: int | None = None) -> list[Attempt]:
    """Google cluster-data 2011 `task_events` parts: the runs of every task.

    A run starts at SCHEDULE and ends at EVICT, FAIL, FINISH, KILL or LOST: 'failed' for
    EVICT, FAIL and LOST, 'success' for FINISH, 'killed' for KILL (a user or the
    scheduler removed the task; it is not retried). Runs still open at the end of the
    sample, and tasks whose SCHEDULE is not in the sample, are dropped. The trace has no
    error text: `meta['end_event']` is the only hint of why a run ended. Times are the
    trace's microseconds, in seconds.
    """
    files = sorted(glob.glob(os.path.join(path, "task_events", "*.csv.gz"))
                   or glob.glob(os.path.join(path, "*.csv.gz")))
    open_run: dict[tuple, tuple] = {}
    counts: dict[tuple, int] = collections.defaultdict(int)
    out: list[Attempt] = []
    for fp in files:
        with gzip.open(fp, "rt") as f:
            for line in f:
                r = line.split(",")
                t, job, idx, mach, ev = r[0], r[2], r[3], r[4], int(r[5])
                key = (job, idx)
                if ev == 1:
                    open_run[key] = (int(t) / 1e6, mach, r)
                elif ev in (2, 3, 4, 5, 6) and key in open_run:
                    t0, m0, r0 = open_run.pop(key)
                    outcome = {2: "failed", 3: "failed", 6: "failed", 4: "success", 5: "killed"}[ev]
                    out.append(Attempt("google", f"{job}/{idx}", counts[key], t0, int(t) / 1e6,
                                       outcome, m0 or None, "", None, job,
                                       {"end_event": _G[ev], "priority": int(r0[8] or 0),
                                        "sched_class": r0[7], "cpu": float(r0[9] or 0),
                                        "mem": float(r0[10] or 0)}))
                    counts[key] += 1
    out.sort(key=lambda x: (x.end, x.group, x.n))
    return out


LOADERS = {"loghub-hadoop": hadoop, "philly": philly, "google-2011": google}
