"""`remediator dbt …`: a retried dbt task runs only what failed (docs/dbt.md).

    remediator dbt build|run|test|seed|snapshot [dbt's own options]

The first attempt runs the command as written. A later attempt of the same task runs
`dbt retry` on what the previous attempt left in its run_results.json, which is dbt's own
selection of the failed and skipped nodes. So does a late run (recover.py): a reschedule
keeps the try number, so it resumes from what the run before it left under that number. Whenever that state cannot be trusted the
whole command runs, and the task log says why.

State is kept per DAG run, task, map index and command, one directory per attempt:

    <state>/runs/<instance>/<command>/attempt-<n>/   state.json, run_results.json, target/
    <state>/writes/<instance>-<command>-<n>.json     which nodes that attempt wrote

<state> is REMEDIATOR_DBT_STATE_DIR, or `remediator/` in the project's target path. Each
attempt gets its own --target-path, so two runs of one project never share
run_results.json; it and manifest.json are copied back to the usual target path.

Success is judged over all attempts: every node of the first selection succeeded in one.
The last line of a failed attempt is a verdict the Airflow policy reads
(jobtypes/airflow_task), so that errors in the SQL or the data are not retried.
"""
from __future__ import annotations

import datetime
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys

from remediator import config
from remediator.jobtypes.airflow_task import DBT_VERDICT, signature

RESUMABLE = ("build", "run", "test", "seed", "snapshot")
# dbt's other commands, so that an option's value is never taken for the command
OTHER = ("retry", "compile", "docs", "source", "deps", "debug", "ls", "list", "parse", "show",
         "clean", "clone", "run-operation", "init")
BAD = frozenset(("error", "fail", "skipped", "partial success", "runtime error"))
# What `dbt retry` accepts; it remembers everything else from the previous run_results.json
RETRY_VALUE = ("-t", "--target", "--profile", "--profiles-dir", "--project-dir", "--vars",
               "--threads", "--log-path", "--log-format", "--log-level")
RETRY_FLAG = ("-f", "--full-refresh", "--warn-error", "-q", "--quiet", "--no-use-colors",
              "--use-colors", "--no-partial-parse", "--no-version-check")
# Commands with these are not resumed: the reason is what the task log says
NOT_RESUMED = {
    "-x": "--fail-fast leaves nodes out of run_results.json",
    "--fail-fast": "--fail-fast leaves nodes out of run_results.json",
    "--state": "the command reads its own --state",
    "--defer": "the command defers to another state",
    "--no-write-json": "--no-write-json leaves no run_results.json",
}
# Errors that running the same SQL on the same data repeats
SQL_ERRORS = re.compile(
    r"syntax error|column \S+ (?:of relation \S+ )?does not exist|invalid input syntax"
    r"|(?:function|operator|type) .{0,200}does not exist|division by zero"
    r"|violates \S+ constraint|is ambiguous|must appear in the group by|compilation error"
    r"|cannot cast", re.I | re.S)
LOST_TOO = re.compile(r"connection already closed", re.I)
SKIP_DIRS = frozenset(("target", "logs", ".git", "__pycache__", ".venv", "node_modules"))
KEEP_DAYS = 7


def say(text: str) -> None:
    print(f"remediator dbt: {text}", flush=True)


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def _sha(*parts) -> str:
    h = hashlib.sha256()
    for p in parts:
        h.update(p if isinstance(p, bytes) else str(p).encode())
        h.update(b"\0")
    return h.hexdigest()


def command_of(args: list[str]) -> tuple[str | None, int]:
    """Return (dbt command, its position), or (None, -1)."""
    for i, a in enumerate(args):
        if a in RESUMABLE or a in OTHER:
            return a, i
    return None, -1


def option(args: list[str], *names: str) -> str | None:
    """Return the value of the last `--name value` or `--name=value` of any of `names`."""
    found = None
    for i, a in enumerate(args):
        if a in names and i + 1 < len(args):
            found = args[i + 1]
        elif "=" in a and a.split("=", 1)[0] in names:
            found = a.split("=", 1)[1]
    return found


def retry_args(args: list[str]) -> list[str]:
    """Turn a dbt command line into the `dbt retry` one that goes with it: the options
    before the command stay, and of those after it the ones `retry` accepts."""
    _, at = command_of(args)
    kept, i, rest = [], 0, args[at + 1:]
    while i < len(rest):
        a = rest[i]
        name = a.split("=", 1)[0]
        if name in RETRY_VALUE:
            kept += rest[i:i + (1 if "=" in a else 2)]
            i += 1 if "=" in a else 2
            continue
        if a in RETRY_FLAG:
            kept.append(a)
        i += 1
    return args[:at] + ["retry"] + kept


def instance() -> dict | None:
    """Which task instance this is, from what Airflow puts in a task's environment."""
    env = os.environ
    names = ("DAG_ID", "DAG_RUN_ID", "TASK_ID", "TRY_NUMBER", "MAP_INDEX")
    values = [env.get(f"AIRFLOW_CTX_{n}") for n in names]
    if not all(values):
        return None
    out = dict(zip(("dag_id", "run_id", "task_id", "try_number", "map_index"), values))
    out["try_number"] = int(out["try_number"])
    # Set by the plugin: how often this try was rescheduled (Airflow's own count)
    out["late"] = int(env.get("AIRFLOW_CTX_RESCHEDULE_COUNT") or 0)
    return out


class Project:
    """The dbt project a command line runs, as far as this module needs it."""

    def __init__(self, args: list[str]) -> None:
        env = os.environ
        given = option(args, "--project-dir") or env.get("DBT_PROJECT_DIR")
        start = pathlib.Path(given or ".").resolve()
        found = [p for p in (start, *([] if given else start.parents))
                 if (p / "dbt_project.yml").is_file()]
        if not found:
            raise LookupError(f"no dbt_project.yml in {start}")
        self.dir = found[0]
        text = (self.dir / "dbt_project.yml").read_text(encoding="utf-8", errors="replace")
        self.name = self._yaml(text, "name") or self.dir.name
        target = (option(args, "--target-path") or env.get("DBT_TARGET_PATH")
                  or self._yaml(text, "target-path") or "target")
        self.target_path = (self.dir / target).resolve()
        profiles = option(args, "--profiles-dir") or env.get("DBT_PROFILES_DIR")
        candidates = [pathlib.Path(profiles)] if profiles else [pathlib.Path.cwd(),
                                                               pathlib.Path.home() / ".dbt"]
        self.profiles = next((c / "profiles.yml" for c in candidates
                              if (c / "profiles.yml").is_file()), None)
        self.target = "/".join((option(args, "--profile") or "", option(args, "-t", "--target")
                                or env.get("DBT_TARGET") or ""))

    @staticmethod
    def _yaml(text: str, key: str) -> str | None:
        m = re.search(rf"^{key}:\s*['\"]?([^'\"#\n]+)", text, re.M)
        return m.group(1).strip() if m else None

    def version(self, state: pathlib.Path) -> tuple[str, str]:
        """Return (hash of the project's files and profiles.yml, hash of the environment
        it reads: every DBT_* variable and every name it passes to env_var())."""
        files, names = hashlib.sha256(), set()
        paths = []
        for root, dirs, found in os.walk(self.dir):
            dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS
                             and pathlib.Path(root, d) not in (self.target_path, state))
            paths += [pathlib.Path(root, f) for f in sorted(found) if not f.startswith(".")]
        for path in paths + ([self.profiles] if self.profiles else []):
            if not path.is_file():
                continue
            data = path.read_bytes()
            files.update(_sha(os.path.relpath(path, self.dir), data).encode())
            if path.suffix in (".sql", ".yml", ".yaml", ".py"):
                names.update(re.findall(rb"env_var\(\s*['\"]([A-Za-z0-9_]+)", data))
        read = {n.decode() for n in names}
        read |= {k for k in os.environ if k.startswith("DBT_")
                 and k not in ("DBT_TARGET_PATH", "DBT_LOG_PATH")}
        return files.hexdigest(), _sha(*(f"{k}={os.environ.get(k)}" for k in sorted(read)))


def _write_json(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(value), encoding="utf-8")
    tmp.replace(path)


def previous_state(folder: pathlib.Path, expect: dict) -> tuple[dict | None, str]:
    """Return (the state of the attempt in `folder`, "") if the next attempt may resume
    from it, else (None, why the whole command has to run)."""
    if not folder.is_dir():
        return None, ("the previous attempt left no state here (another worker host, a "
                      "cleaned directory, or a different command)")
    try:
        state = json.loads((folder / "state.json").read_text(encoding="utf-8"))
        nodes = state["nodes"]
        if nodes is None:
            return None, "the previous attempt ended before dbt wrote run_results.json"
        data = (folder / "run_results.json").read_bytes()
        if _sha(data) != state["results_sha256"]:
            return None, "the previous attempt's run_results.json is damaged or was replaced"
        json.loads(data)["results"]
        bad = [n for n in nodes.values() if n["status"] in BAD]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None, "the previous attempt's saved state is missing or damaged"
    if state.get("project") != expect["project"]:
        return None, "the project's files or profiles.yml changed since the previous attempt"
    if state.get("env") != expect["env"]:
        return None, "an environment variable the project reads changed"
    if state.get("broken"):
        return None, state["broken"]
    if not bad:
        return None, "the previous attempt succeeded, so this is a new request"
    failed = [n for n in bad if n["status"] != "skipped"]
    if any(n["status"] == "fail" for n in failed):
        return None, ("a test failed in the previous attempt: dbt retry would test the same "
                      "data again without building it again")
    if failed and all(n["deterministic"] for n in failed):
        return None, ("every error of the previous attempt was in the SQL or the data, so "
                      "rebuilding only those nodes would read the same input again")
    return state, ""


def has_results(folder: pathlib.Path) -> bool:
    """True if the attempt in `folder` got as far as knowing which nodes are left."""
    try:
        return json.loads((folder / "state.json").read_text(encoding="utf-8"))["nodes"] is not None
    except (OSError, ValueError, KeyError, TypeError):
        return False


def overwritten_by(state_dir: pathlib.Path, me: str, project: Project, inputs: str,
                   previous: dict) -> str | None:
    """Return why the nodes that succeeded earlier cannot be relied on: another task
    instance has written them since, with other --vars or environment."""
    relied = {uid for uid, n in previous["nodes"].items() if n["status"] not in BAD}
    for path in (state_dir / "writes").glob("*.json"):
        try:
            other = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if (other.get("instance") == me or other.get("name") != project.name
                or other.get("target") != project.target or other.get("inputs") == inputs
                or (other.get("finished") or "9") <= previous["started"]):
            continue
        if other.get("nodes") is None or relied & set(other["nodes"]):
            return ("another run of this project, with different vars or environment, has "
                    "written to the same target since the previous attempt")
    return None


def classify_node(status: str, message: str) -> tuple[str, str | None, bool]:
    """Return (error_code, failure_mode, deterministic) for one failed node."""
    if status == "fail":
        return "validation_failed", "check_failed", True
    if SQL_ERRORS.search(message):
        return "non_resource", "sql_error", True
    if LOST_TOO.search(message):
        return "connection_lost", "db_lost", False
    hit = signature([message])
    if not hit:
        return "unknown", None, False
    code, mode, _ = hit
    return code, mode, code in ("auth_rejected", "permission_denied")


def repeatable(node: dict) -> bool:
    """True if running a node again after it may have committed gives the same result:
    what it builds is replaced or merged by key, and no hook adds side effects."""
    cfg = node.get("config") or {}
    if cfg.get("pre-hook") or cfg.get("post-hook"):
        return False
    how = cfg.get("materialized")
    if node.get("resource_type") in ("test", "unit_test"):
        return True
    if how in ("view", "table", "seed", "snapshot", "materialized_view"):
        return True
    return (how == "incremental" and bool(cfg.get("unique_key"))
            and cfg.get("incremental_strategy") in (None, "default", "merge", "delete+insert"))


def read_results(target: pathlib.Path) -> tuple[dict, list[str], bytes] | None:
    """Return (nodes, failed hooks, run_results.json) of an attempt, or None if dbt
    wrote none."""
    try:
        data = (target / "run_results.json").read_bytes()
        results = json.loads(data)["results"]
    except (OSError, ValueError, KeyError):
        return None
    try:
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        known = {**(manifest.get("nodes") or {}), **(manifest.get("unit_tests") or {})}
    except (OSError, ValueError):
        known = {}
    nodes, hooks = {}, []
    for r in results:
        uid, status = r.get("unique_id") or "", str(r.get("status") or "").lower()
        if uid.startswith("operation."):
            if status in BAD:
                hooks.append(uid)
            continue
        entry = {"status": status, "deterministic": False}
        if status in BAD and status != "skipped":
            message = " ".join(str(r.get("message") or "").split())
            code, mode, fixed = classify_node(status, message)
            entry.update(code=code, mode=mode, deterministic=fixed, message=message[:240],
                         materialized=(known.get(uid, {}).get("config") or {}).get("materialized"),
                         repeatable=repeatable(known.get(uid) or {}))
        nodes[uid] = entry
    return nodes, hooks, data


def verdict(nodes: dict) -> tuple[str, str | None] | None:
    """The one error code the task's failure is judged as, from its failed nodes."""
    failed = [n for n in nodes.values() if n["status"] in BAD and n["status"] != "skipped"]
    if not failed:
        return None
    again = [n for n in failed if not n["deterministic"]]
    if not again:
        for code in ("auth_rejected", "permission_denied", "non_resource"):
            hit = next((n for n in failed if n["code"] == code), None)
            if hit:
                return code, hit["mode"]
        return "validation_failed", "check_failed"
    if any(n["code"] == "connection_lost" and not n["repeatable"] for n in again):
        return "connection_lost", "db_lost"
    # A node that is replaced or merged by key may have committed and still is safe to run
    order = ("db_conflict", "db_unavailable", "connection_lost")
    hit = min(again, key=lambda n: order.index(n["code"]) if n["code"] in order else len(order))
    if hit["code"] == "connection_lost":
        return "db_unavailable", "connection_broke_repeatable"
    return hit["code"], hit["mode"]


def report(nodes: dict) -> None:
    """Say what is still failing, and which of it a retry can help."""
    failed = {u: n for u, n in nodes.items() if n["status"] in BAD and n["status"] != "skipped"}
    skipped = sum(n["status"] == "skipped" for n in nodes.values())
    for title, fixed in (("may pass on a retry", False),
                         ("error in the SQL or the data, a retry does not fix it", True)):
        group = sorted(u for u, n in failed.items() if n["deterministic"] is fixed)
        if not group:
            continue
        say(f"{len(group)} node(s) failed, {title}:")
        for uid in group[:20]:
            n = failed[uid]
            note = ("" if fixed or n["code"] != "connection_lost" or n["repeatable"] else
                    f" [{n['materialized']}: may have committed, running it again can write twice]")
            say(f"  {uid} ({n['code']}){note}: {n['message'][:160]}")
    say(f"{len(nodes) - len(failed) - skipped} of {len(nodes)} node(s) have succeeded, "
        f"{len(failed)} failed, {skipped} skipped")


def _prune(state_dir: pathlib.Path) -> None:
    old = datetime.datetime.now().timestamp() - KEEP_DAYS * 86400
    for path in [*state_dir.glob("runs/*"), *state_dir.glob("writes/*.json")]:
        try:
            if path.stat().st_mtime < old:
                shutil.rmtree(path) if path.is_dir() else path.unlink()
        except OSError:
            pass


def _keep(save) -> None:
    """Save for the next attempt; dbt has run, so a full disk must not change the result."""
    try:
        save()
    except OSError as exc:
        say(f"could not save this attempt ({exc}); the next one runs the whole command")


def _call(line: list[str]) -> int:
    """Run dbt and return the exit code a shell would: 128+n when signal n ended it."""
    code = subprocess.call(line)
    return 128 - code if code < 0 else code


def not_core_1(binary: str) -> str | None:
    """Return None for dbt Core 1.x, else why not. Resume was tested with 1.x only; dbt
    v2 (`dbt 2.0.20`, `dbt-oss 2.0.15`) does not print an `installed:` line."""
    try:
        done = subprocess.run([binary, "--version"], capture_output=True, text=True,
                              timeout=60)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"`dbt --version` did not answer ({type(exc).__name__})"
    text = done.stdout + done.stderr
    if re.search(r"installed:\s*1\.\d", text):
        return None
    said = next((line.strip() for line in text.splitlines() if line.strip()), "nothing")
    return (f"resume needs dbt Core 1.x, and `dbt --version` says '{said[:80]}' (dbt v2 is "
            f"not supported yet)")


def _plain(binary: str, args: list[str], why: str | None = None) -> int:
    if why:
        say(f"{why}; running the command as written")
    return _call([binary, *args])


def run(args: list[str]) -> int:
    """Run one `remediator dbt` command and return its exit code."""
    binary = shutil.which(config.DBT_BIN)
    if not binary:
        say(f"'{config.DBT_BIN}' is not on PATH; set REMEDIATOR_DBT_BIN to the dbt executable")
        return 127
    command, _ = command_of(args)
    if command not in RESUMABLE or "--help" in args or "-h" in args:
        return _plain(binary, args)
    who = instance()
    if not who:
        return _plain(binary, args,
                      "this is not a task whose DAG run, try number and map index Airflow "
                      "names (the map index needs the package installed in Airflow)")
    for name, why in NOT_RESUMED.items():
        if name in args:
            return _plain(binary, args, why)
    why = not_core_1(binary)
    if why:
        return _plain(binary, args, why)
    try:
        project = Project(args)
        state_dir = pathlib.Path(config.DBT_STATE_DIR or project.target_path
                                 / "remediator").resolve()
        state_dir.mkdir(parents=True, exist_ok=True)
        _prune(state_dir)
        version, env = project.version(state_dir)
    except (OSError, LookupError) as exc:
        return _plain(binary, args, f"nothing can be saved ({exc})")

    attempt, late = who["try_number"], who["late"]
    named = f"try {attempt}" + (f", late run {late}" if late else "")
    me = _sha(who["dag_id"], who["run_id"], who["task_id"], who["map_index"])[:24]
    what = _sha(*args)[:16]
    base = state_dir / "runs" / me / what
    folder = base / f"attempt-{attempt}"
    inputs = _sha(option(args, "--vars"), "-f" in args or "--full-refresh" in args, env)
    expect = {"project": version, "env": env}

    # The latest run that says where things stand: for a late run the one before it under
    # the same try number, unless it got no results and carried nothing
    source = base / f"attempt-{attempt - 1}" if attempt > 1 else None
    if late and (source is None or has_results(folder)):
        source = folder
    previous = None
    if source and config.DBT_RESUME:
        previous, why = previous_state(source, expect)
        if previous:
            why = overwritten_by(state_dir, me, project, inputs, previous)
            previous = None if why else previous
        if not previous:
            say(f"running the whole command: {why}")
    elif source:
        say("running the whole command: REMEDIATOR_DBT_RESUME=off")

    try:
        # Read before this run's folder, which may be where it comes from, is emptied
        carried = (source / "run_results.json").read_bytes() if previous else None
        target = folder / "target"
        shutil.rmtree(folder, ignore_errors=True)
        target.mkdir(parents=True)
        state = {**who, **expect, "command": args, "started": _now(), "nodes": None}
        if previous:
            # Carried over until this attempt has results: if dbt ends without writing any
            # (the database refused it at start), the next attempt resumes from the same place
            (folder / "run_results.json").write_bytes(carried)
            state.update(nodes=previous["nodes"], results_sha256=previous["results_sha256"],
                         started=previous["started"])
            (folder / "from").mkdir()
            (folder / "from" / "run_results.json").write_bytes(carried)
        _write_json(folder / "state.json", state)
        for name in ("partial_parse.msgpack",):
            if (project.target_path / name).is_file():
                shutil.copy(project.target_path / name, target / name)

        record = state_dir / "writes" / (f"{me}-{what}-{attempt}"
                                         + (f"-{late}" if late else "") + ".json")
        written = {"instance": me, "name": project.name, "target": project.target,
                   "inputs": inputs, "finished": None, "nodes": None}
        if command != "test":
            _write_json(record, written)
    except OSError as exc:
        return _plain(binary, args, f"nothing can be saved ({exc})")

    if previous:
        todo = sum(n["status"] in BAD for n in previous["nodes"].values())
        say(f"{named}: resuming with `dbt retry`, {todo} of {len(previous['nodes'])} "
            f"node(s) failed or were skipped")
        line = [*retry_args(args), "--state", str(folder / "from")]
    else:
        line = list(args)
    code = _call([binary, *line, "--target-path", str(target)])

    got = read_results(target)
    if command != "test":
        ran = None if got is None else [u for u, n in got[0].items() if n["status"] != "skipped"]
        _keep(lambda: _write_json(record, {**written, "finished": _now(), "nodes": ran}))
    for name in ("run_results.json", "manifest.json", "partial_parse.msgpack"):
        if (target / name).is_file():
            try:
                shutil.copy(target / name, project.target_path / name)
            except OSError:
                pass
    if got is None:
        say(f"dbt exited {code} without run_results.json")
        return code or 1

    nodes, hooks, data = got
    lost = []
    if previous:
        lost = [u for u, n in previous["nodes"].items() if n["status"] in BAD and u not in nodes]
        nodes = {**previous["nodes"], **nodes}
    state.update(nodes=nodes, results_sha256=_sha(data), finished=_now(), exit=code,
                 broken=("a hook (on-run-start/on-run-end) failed" if hooks else
                         "dbt retry did not run every failed node" if lost else None))
    _keep(lambda: ((folder / "run_results.json").write_bytes(data),
                   _write_json(folder / "state.json", state)))

    bad = [u for u, n in nodes.items() if n["status"] in BAD]
    if not bad and not lost and code == 0:
        if previous:
            say(f"all {len(nodes)} node(s) of the selection have succeeded across attempts")
        return 0
    report(nodes)
    if lost:
        say(f"not run by dbt retry: {', '.join(sorted(lost)[:10])}; the next attempt runs "
            f"the whole command")
    judged = verdict(nodes)
    if judged:
        print(f"{DBT_VERDICT} {judged[0]} {judged[1] or '-'}", flush=True)
    return code or 1


def main(argv: list[str]) -> int:
    try:
        return run(argv)
    except KeyboardInterrupt:
        return 130
