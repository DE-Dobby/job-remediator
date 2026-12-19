"""Find out what a spark-submit ran with when nothing told the remediator.

An `adjust` rule steps a setting from its current value (1g to 1536m), so a job whose
settings are unknown cannot be adjusted. `remediator spark-submit` writes them into the task
log. A task that calls spark-submit without it (a BashOperator, a subprocess) leaves them
only where they were written down, and this module reads each of those places, weakest
first, and stops where it has nothing:

    spark-defaults.conf   $SPARK_CONF_DIR, else $SPARK_HOME/conf, of the process judging
    the command line      the spark-submit command the task logged ("Running command: ...",
                          or a line a Python task printed): options, --conf, --properties-file
    the driver output     `--verbose` prints the properties spark-submit resolved; INFO lines
                          say the executor memory the master granted. Spark logs at WARN
                          unless told otherwise, so they are often absent
    the Standalone master its web UI's /json lists the applications it ran with the memory
                          per executor it gave each, and the memory and cores of every worker
    an event log          the SparkListenerEnvironmentUpdate event of the application holds
                          every Spark property, when its directory can be read here
                          (REMEDIATOR_SPARK_EVENT_LOG_DIR)
    a History Server      /applications/<id>/environment, when REMEDIATOR_HISTORY_URL is set

Each later source overrides the earlier ones for the keys it knows: what the application ran
with is more reliable than what the command line asked for. Everything is best effort: a
source that cannot be read is skipped, one request waits at most REMEDIATOR_SPARK_UI_TIMEOUT_S,
and nothing here raises. `config.sources` says where every setting came from.

    discover(records, ...)   -> {"config": {...}, "sources": {...}, "app": {...}} or None
"""
from __future__ import annotations

import ast
import json
import os
import pathlib
import re
import shlex
import urllib.error
import urllib.parse
import urllib.request

from remediator import config
from remediator import spark_submit as ss
from remediator.jobtypes import tasklog

# Output that only a Spark driver prints
SPARK_OUTPUT = re.compile(
    r"org\.apache\.spark|\bSparkContext\b|\bpy4j\b|Setting default log level|"
    r"Using Spark's default log4j|Running Spark version|\bSparkUI\b|\bTaskSetManager\b|"
    r"\bStandaloneAppClient\b|\bSparkSession\b")
# What stands before a spark-submit that runs somewhere else
REMOTE = {"ssh", "scp", "sshpass", "docker", "podman", "kubectl", "ansible", "ansible-playbook"}
CONTROL = {"&&", "||", ";", "|", "&", ">", ">>", "<", "2>", "2>&1", "(", ")"}
TIMEOUT_S = lambda: float(config.get("REMEDIATOR_SPARK_UI_TIMEOUT_S", "2") or 2)   # noqa: E731


# ---------------------------------------------------------------- the command line

def _shell_text(event: str) -> str | None:
    """Return the shell text of a log line that runs spark-submit, or None.

    A BashOperator logs `Running command: ['/usr/bin/bash', '-c', '<text>']`; anything else
    is taken as the text itself (a Python task that printed its command)."""
    if "spark-submit" not in event:
        return None
    if re.match(r"\s*Running command:\s*[^\[\s]", event):
        return None        # an SSH operator logs the command it sends elsewhere, as plain text
    m = re.match(r"\s*Running command:\s*(\[.*\])\s*$", event, re.S)
    if m:
        try:
            argv = ast.literal_eval(m.group(1))
        except (ValueError, SyntaxError):
            return None
        if not (isinstance(argv, list) and all(isinstance(a, str) for a in argv)):
            return None
        return argv[argv.index("-c") + 1] if "-c" in argv[:-1] else shlex.join(argv)
    return event


def _tokens(text: str) -> list[str]:
    lex = shlex.shlex(text.replace("\\\n", " ").replace("\n", " ; "), posix=True,
                      punctuation_chars=True)
    lex.whitespace_split = True
    lex.commenters = ""
    try:
        return list(lex)
    except ValueError:                 # an unbalanced quote: the line is not a command
        return []


def parse_command(text: str) -> ss.Submit | None:
    """Return the spark-submit invocation in a shell text, or None.

    Only a spark-submit this machine runs counts: one behind `ssh`, `docker` or `kubectl`
    runs elsewhere with settings the text does not show. A value with an unresolved
    `$VAR` is dropped, not guessed.
    """
    toks = _tokens(text)
    for i, t in enumerate(toks):
        if pathlib.PurePosixPath(t).name not in ("spark-submit", "spark-submit.cmd"):
            continue
        before = [b for b in toks[:i] if b not in CONTROL]
        if any(pathlib.PurePosixPath(b).name in REMOTE for b in before):
            return None
        args = []
        for a in toks[i + 1:]:
            if a in CONTROL:
                break
            args.append(a)
        try:
            sub = ss.parse(args)
        except ss.SubmitError:
            return None
        for k in [k for k, v in sub.confs.items() if "$" in v]:
            del sub.confs[k]
        sub.opts = [(o, v) for o, v in sub.opts if v is None or "$" not in v]
        return sub
    return None


def logged_command(records: list[dict]) -> ss.Submit | None:
    """The last spark-submit command a task log shows it ran on this machine, or None."""
    found = None
    for r in records:
        if not tasklog.is_output(r):
            continue
        text = _shell_text(str(r.get("event") or ""))
        sub = parse_command(text) if text else None
        if sub is not None:
            found = sub
    return found


def is_spark_task(records: list[dict]) -> bool:
    """True if the task ran Spark here: its output is a Spark driver's, or it logged a
    local spark-submit command."""
    out = [str(r.get("event") or "") for r in records if tasklog.is_output(r)]
    return any(SPARK_OUTPUT.search(e) for e in out) or logged_command(records) is not None


# ---------------------------------------------------------------- the driver's own output

VERBOSE = re.compile(r"^\s*\((spark\.[\w.\-]+),(.*)\)\s*$")
GRANTED = re.compile(r"Granted executor ID (\S+) on hostPort \S+ with (\d+) core\(s\), "
                     r"([\d.]+) (MiB|GiB) RAM")
APP_ID = re.compile(r"\b(app-\d{14}-\d{4}|application_\d+_\d+|local-\d{10,})\b")
NO_RESOURCES = "Initial job has not accepted any resources"
FINISHED = re.compile(r"Finished task \S+ in stage \S+ \(TID \d+\) in (\d+) ms on \S+ "
                      r"\(executor \S+\) \((\d+)/(\d+)\)")


def output_facts(records: list[dict]) -> dict:
    """Read what a Spark driver's output says about how the job ran.

    Returns:
        props: {spark.x: value} from a `--verbose` run.
        executor_memory, executor_cores: what the master granted, from the INFO line.
        app_id: the application id, if the output has one.
        no_resources: how many times the driver said no worker accepted its job.
        last_task_at: timestamp of the last "Finished task" line; tasks_done, tasks_total
            from it.
    """
    out: dict = {"props": {}, "executor_memory": None, "executor_cores": None, "app_id": None,
                 "no_resources": 0, "last_task_at": None, "tasks_done": None,
                 "tasks_total": None}
    for r in records:
        if not tasklog.is_output(r):
            continue
        line = str(r.get("event") or "")
        m = VERBOSE.match(line)
        if m:
            out["props"][m.group(1)] = m.group(2)
        g = GRANTED.search(line)
        if g:
            mib = float(g.group(3)) * (1024 if g.group(4) == "GiB" else 1)
            out["executor_memory"], out["executor_cores"] = f"{int(mib)}m", int(g.group(2))
        a = APP_ID.search(line)
        if a and not out["app_id"]:
            out["app_id"] = a.group(1)
        if NO_RESOURCES in line:
            out["no_resources"] += 1
        f = FINISHED.search(line)
        if f:
            out["last_task_at"] = r.get("timestamp")
            out["tasks_done"], out["tasks_total"] = int(f.group(2)), int(f.group(3))
    return out


# ---------------------------------------------------------------- a master, an event log, a history server

def _get_json(url: str):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=TIMEOUT_S()) as resp:     # noqa: S310
        return json.loads(resp.read().decode("utf-8", "replace"))


def master_ui(master: str | None) -> str | None:
    """The Standalone master's web UI base URL: REMEDIATOR_SPARK_MASTER_UI, or the master's
    own host on Spark's default UI port 8080 (`off` turns it off)."""
    setting = (config.get("REMEDIATOR_SPARK_MASTER_UI", "") or "").strip()
    if setting.lower() == "off":
        return None
    if setting:
        return setting.rstrip("/")
    m = re.match(r"spark://([^:/,]+)", master or "")
    return f"http://{m.group(1)}:8080" if m else None


def standalone(master: str | None, started: str | None, ended: str | None,
               name: str | None = None, app_id: str | None = None) -> dict | None:
    """Ask the Standalone master which application this task ran and what it gave it.

    Returns:
        {app: {id, name, memory_per_executor ('2048m'), cores, state}, workers: [{memory,
        cores}]} or None. The application is the one with the given id, else the one that
        started inside the task's window (and has the given name); more than one candidate
        is no answer.
    """
    base = master_ui(master)
    if not base:
        return None
    try:
        data = _get_json(f"{base}/json/")
    except (OSError, ValueError):
        return None
    workers = [{"memory": w.get("memory"), "cores": w.get("cores"), "state": w.get("state")}
               for w in data.get("workers") or []]
    apps = (data.get("activeapps") or []) + (data.get("completedapps") or [])
    if app_id:
        hits = [a for a in apps if a.get("id") == app_id]
    else:
        lo, hi = _ms(started), _ms(ended)
        hits = [a for a in apps if lo is not None and hi is not None
                and lo - 5000 <= (a.get("starttime") or 0) <= hi + 5000]
        if name:
            hits = [a for a in hits if a.get("name") == name] or hits
    if len(hits) != 1:
        return {"app": None, "workers": workers, "candidates": len(hits)}
    a = hits[0]
    return {"app": {"id": a.get("id"), "name": a.get("name"), "cores": a.get("cores"),
                    "memory_per_executor": (f"{a['memoryperexecutor']}m"
                                            if isinstance(a.get("memoryperexecutor"), int) else None),
                    "state": a.get("state")},
            "workers": workers, "candidates": 1}


def _ms(stamp: str | None) -> int | None:
    import datetime
    try:
        return int(datetime.datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).timestamp() * 1000)
    except (TypeError, ValueError):
        return None


def event_log(directory: str | None, app_id: str | None) -> dict:
    """Return the Spark properties of an application from its event log, or {}.

    Reads the plain (not compressed) log of one application: `<dir>/<app id>`, with or
    without `.inprogress`, or the rolling `eventlog_v2_<app id>/events_1_<app id>`."""
    if not directory or not app_id:
        return {}
    base = pathlib.Path(re.sub(r"^file:(//)?", "", directory))
    for path in (base / app_id, base / f"{app_id}.inprogress",
                 base / f"eventlog_v2_{app_id}" / f"events_1_{app_id}"):
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if '"SparkListenerEnvironmentUpdate"' in line:
                        props = json.loads(line).get("Spark Properties") or {}
                        return {str(k): str(v) for k, v in props.items()}
        except (OSError, ValueError):
            continue
    return {}


def history(url: str | None, app_id: str | None) -> dict:
    """Return the Spark properties of an application from a History Server (or a running
    driver's) REST API, or {}."""
    if not url or not app_id:
        return {}
    try:
        env = _get_json(f"{url.rstrip('/')}/applications/{urllib.parse.quote(app_id)}/environment")
    except (OSError, ValueError):
        return {}
    return {str(k): str(v) for k, v in env.get("sparkProperties") or []}


def event_log_progress(directory: str | None, app_id: str | None) -> dict:
    """Return when the application's last task ended, from its plain event log, or {}.

    {last_task_at: ISO time, tasks_ended: n}. The log is written in blocks, so the last task
    can be a few seconds later than the log says."""
    if not directory or not app_id:
        return {}
    base = pathlib.Path(re.sub(r"^file:(//)?", "", directory))
    for path in (base / app_id, base / f"{app_id}.inprogress",
                 base / f"eventlog_v2_{app_id}" / f"events_1_{app_id}"):
        last, n = None, 0
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if '"SparkListenerTaskEnd"' not in line:
                        continue
                    try:
                        t = json.loads(line).get("Task Info", {}).get("Finish Time")
                    except ValueError:
                        continue
                    if isinstance(t, int) and t > 0:
                        n, last = n + 1, max(last or 0, t)
        except OSError:
            continue
        if last:
            import datetime
            return {"last_task_at": datetime.datetime.fromtimestamp(
                last / 1000, datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
                "tasks_ended": n}
    return {}


def progress(records: list[dict], found: dict | None, failed_at: str | None) -> dict:
    """Return how far the job had got when the task ended, for a task that ran past its
    deadline: {last_task_at, source, tasks_done, tasks_total, no_resources, failed_at,
    last_output_at}. `source` is the driver output ('Finished task' lines) or the event log."""
    facts = (found or {}).get("facts") or output_facts(records)
    out = {"last_task_at": facts["last_task_at"], "source": "driver output" if facts["last_task_at"] else None,
           "tasks_done": facts["tasks_done"], "tasks_total": facts["tasks_total"],
           "no_resources": facts["no_resources"], "failed_at": failed_at,
           "last_output_at": next((r.get("timestamp") for r in reversed(records)
                                   if tasklog.is_output(r)), None)}
    if not out["last_task_at"] and found:
        log = event_log_progress(config.get("REMEDIATOR_SPARK_EVENT_LOG_DIR", "")
                                 or _event_dir(found["config"].get("conf") or {}), found.get("app_id"))
        if log:
            out.update(last_task_at=log["last_task_at"], source="event log",
                       tasks_done=log["tasks_ended"])
    return out


# ---------------------------------------------------------------- putting it together

def discover(records: list[dict], offline: bool = False) -> dict | None:
    """Reconstruct the settings a task's spark-submit ran with, or None if nothing is known.

    Args:
        records: the task log's records.
        offline: use only the records: nothing is read from spark-defaults.conf, a
            properties file, a Standalone master, an event log or a History Server.

    Returns:
        {config, sources, app, workers}: `config` in the shape spark_submit.config_of gives
        (the classifier and the rules read it); `sources` maps every setting to the place it
        came from; `app` and `workers` are the Standalone master's answer, when it gave one.
    """
    sub = logged_command(records)
    facts = output_facts(records)
    if (sub is None and not facts["props"] and not facts["executor_memory"]
            and (offline or (config.get("REMEDIATOR_SPARK_MASTER_UI") or "off").strip().lower()
                 == "off")):
        return None
    sub = sub or ss.Submit()
    props = {} if offline else dict(ss._defaults())
    sources = {k: "spark-defaults.conf" for k in props}

    def merge(new: dict, source: str) -> None:
        for k, v in new.items():
            props[k] = v
            sources[k] = source

    if sub.option("--properties-file") and not offline:
        merge(ss.read_properties(sub.option("--properties-file")), "properties file")
    merge(sub.confs, "command line")
    for flag, key in ss.FLAGS.items():
        if sub.option(flag) is not None:
            merge({key: sub.option(flag)}, "command line")
    for opt, key in (("--master", "spark.master"), ("--deploy-mode", "spark.submit.deployMode"),
                     ("--name", "spark.app.name")):
        if sub.option(opt):
            merge({key: sub.option(opt)}, "command line")
    merge(facts["props"], "driver output (--verbose)")
    if facts["executor_memory"]:
        merge({"spark.executor.memory": facts["executor_memory"]}, "driver output (granted)")
    if facts["executor_cores"]:
        merge({"spark.executor.cores": str(facts["executor_cores"])}, "driver output (granted)")

    answer, app, app_id = None, None, facts["app_id"]
    if not offline:
        started, ended, _ = tasklog.span(records)
        master = props.get("spark.master")
        answer = standalone(master, started, ended, props.get("spark.app.name"), facts["app_id"])
        app = (answer or {}).get("app")
        app_id = facts["app_id"] or (app or {}).get("id")
        if app and app.get("memory_per_executor"):
            merge({"spark.executor.memory": app["memory_per_executor"]}, "standalone master")
        log_props = event_log(config.get("REMEDIATOR_SPARK_EVENT_LOG_DIR", "")
                              or _event_dir(props), app_id)
        if log_props:
            merge(log_props, "event log")
        hist = history(config.get("REMEDIATOR_HISTORY_URL"), app_id)
        if hist:
            merge(hist, "history server")

    cfg = ss.config_of(ss.Submit(opts=[], confs=props, resource=sub.resource), defaults={})
    # The resource was copied above. Re-reading sub would also open --properties-file.
    biggest = max((w.get("memory") or 0 for w in (answer or {}).get("workers") or []), default=0)
    if biggest:
        cfg["max_worker_memory_mb"] = biggest
    return {"config": ss.redact(cfg), "sources": {k: v for k, v in sources.items()
                                                  if not ss.SECRET_KEY.search(k)},
            "app": app, "workers": (answer or {}).get("workers") or [],
            "app_id": app_id, "facts": facts}


def _event_dir(props: dict) -> str | None:
    """spark.eventLog.dir, if it names a directory this process can see."""
    d = props.get("spark.eventLog.dir")
    if d and re.match(r"(file:(//)?)?/", d):
        path = re.sub(r"^file:(//)?", "", d)
        return path if os.path.isdir(path) else None
    return None
