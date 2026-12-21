"""Run `spark-submit` from an Airflow task with the remediator's decisions applied.

For a task that calls spark-submit itself (a Python @task, a BashOperator) and so has no
SparkApplication to patch. The wrapper does what RemediatedSparkJob does for a
SparkApplication:

    before   the kept and adjusted settings of this job and attempt (core.overrides_for)
             are written into the spark-submit arguments
    during   spark-submit runs; its output is echoed
    after    the log gets what the collector reads (jobtypes/spark/airflow_log.py):
                 spark-submit <job>: conf {json}      the settings the attempt ran with
                 spark| <driver output line>          errors, tracebacks, commits
                 spark-submit <job>: history {json}   History Server evidence, if a URL is set
                 spark-submit <job>: rc=<n> <s>s      the exit code
             and the attempt is recorded (core.record_attempt)

An `adjust` rule has a current value to step from because the wrapper knows the
arguments (and spark-defaults.conf, and Spark's own defaults for memory) it submits with.

    submit(job, args, context=None)     from Python
    remediator spark-submit --job J -- <spark-submit args>     from a shell

Local mode has no executors, so `executor.memory` is applied to the driver's JVM, and
the memory overheads (which only YARN and Kubernetes have) are refused by
airflow_log.blocked().
"""
from __future__ import annotations

import collections
import configparser
import json
import os
import pathlib
import re
import shlex
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from dataclasses import dataclass, field

from remediator import config, core, declared as declarations_of, input_size, verification as checks
from remediator.jobtypes import tasklog

# spark-submit's own options that take a value, and the ones that do not
VALUE_OPTS = {
    "--master", "--deploy-mode", "--class", "--name", "--jars", "--packages",
    "--exclude-packages", "--repositories", "--py-files", "--files", "--archives",
    "--conf", "-c", "--properties-file", "--driver-memory", "--driver-java-options",
    "--driver-library-path", "--driver-class-path", "--executor-memory", "--proxy-user",
    "--driver-cores", "--total-executor-cores", "--executor-cores", "--num-executors",
    "--queue", "--principal", "--keytab", "--kill", "--status", "--jars-dir"}
FLAG_OPTS = {"--supervise", "--verbose", "-v", "--help", "-h", "--version"}
# A dedicated flag and the Spark property it sets (the flag wins over --conf)
FLAGS = {"--driver-memory": "spark.driver.memory", "--driver-cores": "spark.driver.cores",
         "--executor-memory": "spark.executor.memory", "--executor-cores": "spark.executor.cores",
         "--num-executors": "spark.executor.instances"}
# A rule's target path and the property it is applied as
PATHS = {"driver.memory": "spark.driver.memory", "driver.cores": "spark.driver.cores",
         "driver.memoryOverhead": "spark.driver.memoryOverhead",
         "executor.memory": "spark.executor.memory", "executor.cores": "spark.executor.cores",
         "executor.memoryOverhead": "spark.executor.memoryOverhead",
         "executor.instances": "spark.executor.instances"}
SIZES = {"driver_memory": "spark.driver.memory", "driver_cores": "spark.driver.cores",
         "driver_overhead": "spark.driver.memoryOverhead",
         "executor_memory": "spark.executor.memory", "executor_cores": "spark.executor.cores",
         "executor_instances": "spark.executor.instances",
         "executor_overhead": "spark.executor.memoryOverhead"}
DEFAULT_MEMORY = "1g"                    # Spark's own default of both memories
SECRET_KEY = re.compile(r"(?i)password|passwd|secret|token|credential|access[-_.]?key|"
                        r"api[-_.]?key|private[-_.]?key")
APP_ID = re.compile(r"\b(app-\d{14}-\d{4}|application_\d+_\d+|local-\d{10,})\b")
NOISE = re.compile(r"^\S+ \S+ (?:INFO|DEBUG|TRACE) ")
LINE_MAX = 1000                          # the collector's cut
KEEP_LINES = 400                         # driver output lines kept, the last ones
PREFIX = "spark| "


class SubmitError(ValueError):
    """The arguments cannot be understood or an override cannot be applied to them."""


@dataclass
class Submit:
    """A parsed spark-submit command line.

    Attributes:
        opts: [(option, value or None)] in order, every option but --conf.
        confs: {property: value}, from --conf and --properties-file, in order.
        resource: the application (a .py, a .jar) and its arguments, as given.
    """
    opts: list = field(default_factory=list)
    confs: dict = field(default_factory=dict)
    resource: list = field(default_factory=list)

    def option(self, name: str) -> str | None:
        return next((v for o, v in reversed(self.opts) if o == name), None)


def read_properties(path: str | os.PathLike) -> dict:
    """Read a Spark properties file (`key value` per line, `#` comments)."""
    out = {}
    try:
        lines = pathlib.Path(path).read_text().splitlines()
    except OSError:
        return out
    for line in lines:
        line = line.strip()
        if line and not line.startswith("#"):
            key, _, value = re.sub(r"\s*=\s*|\s+", " ", line, count=1).partition(" ")
            out[key] = value.strip()
    return out


def parse(args: list[str]) -> Submit:
    """Split spark-submit's arguments into its options, --conf properties and application.

    Raises:
        SubmitError: an option that needs a value has none.
    """
    sub, i = Submit(), 0
    while i < len(args):
        a = args[i]
        if not a.startswith("-"):
            sub.resource = list(args[i:])
            break
        name, eq, inline = a.partition("=") if a.startswith("--") else (a, "", "")
        if name in FLAG_OPTS:
            sub.opts.append((a, None))
        elif name in VALUE_OPTS:
            if not eq:
                if i + 1 >= len(args):
                    raise SubmitError(f"{a} needs a value")
                i += 1
                inline = args[i]
            if name in ("--conf", "-c"):
                key, sep, val = inline.partition("=")
                if not sep:
                    raise SubmitError(f"--conf {inline}: expected key=value")
                sub.confs[key.strip()] = val
            else:
                sub.opts.append((name, inline))
        else:
            sub.opts.append((a, None))          # an option this wrapper does not know
        i += 1
    return sub


def _first(*values):
    return next((v for v in values if v not in (None, "")), None)


def master_kind(master: str | None) -> str:
    """'local', 'standalone', 'yarn', 'k8s' or 'mesos' (spark-submit with no master is local)."""
    m = (master or "local").strip()
    if m.startswith("local"):
        return "local"
    return {"spark": "standalone", "yarn": "yarn", "k8s": "k8s", "mesos": "mesos"}.get(
        re.split(r"[:/]", m, maxsplit=1)[0], "local" if not m else "standalone")


def _defaults() -> dict:
    """spark-defaults.conf as spark-submit would read it: $SPARK_CONF_DIR, else $SPARK_HOME/conf."""
    for base in (os.environ.get("SPARK_CONF_DIR"),
                 os.environ.get("SPARK_HOME") and f"{os.environ['SPARK_HOME']}/conf"):
        if base and (pathlib.Path(base) / "spark-defaults.conf").is_file():
            return read_properties(pathlib.Path(base) / "spark-defaults.conf")
    return {}


def effective(sub: Submit, defaults: dict | None = None) -> dict:
    """Return every Spark property the submission sets, weakest source first: spark-defaults,
    --properties-file, --conf, then the dedicated flags (which win over --conf)."""
    props = dict(_defaults() if defaults is None else defaults)
    if sub.option("--properties-file"):
        props.update(read_properties(sub.option("--properties-file")))
    props.update(sub.confs)
    for flag, key in FLAGS.items():
        if sub.option(flag) is not None:
            props[key] = sub.option(flag)
    if sub.option("--master"):
        props["spark.master"] = sub.option("--master")
    if sub.option("--deploy-mode"):
        props["spark.submit.deployMode"] = sub.option("--deploy-mode")
    return props


def _number(value):
    return int(value) if isinstance(value, str) and value.isdigit() else value


def config_of(sub: Submit, defaults: dict | None = None) -> dict:
    """Return the settings the attempt runs with, in the shape the classifier reads
    (collector.config_of), plus where it runs.

    A memory nobody set is Spark's own default, 1g. In local mode there is one JVM, the
    driver's: `executor_memory` is its heap, so a rule that steps it has something to
    step from.
    """
    props = effective(sub, defaults)
    kind = master_kind(props.get("spark.master"))
    cfg = {"app_type": "Python" if (sub.resource[:1] or [""])[0].endswith(".py") else "Java",
           "master": props.get("spark.master") or "local[*]", "master_kind": kind,
           "deploy_mode": props.get("spark.submit.deployMode") or "client",
           "env": {}, "defaults": []}
    for name, key in SIZES.items():
        cfg[name] = _number(props.get(key))
    for name, key in (("driver_memory", "spark.driver.memory"),
                      ("executor_memory", "spark.executor.memory")):
        if cfg[name] is None:
            cfg[name], _ = DEFAULT_MEMORY, cfg["defaults"].append(key)
    if kind == "local":
        cfg["executor_memory"] = cfg["driver_memory"]
    cfg["conf"] = {k: v for k, v in props.items()
                   if k not in SIZES.values() and k != "spark.master"}
    return cfg


def redact(cfg: dict) -> dict:
    """Return the config with the value of every secret-looking property removed."""
    out = dict(cfg)
    out["conf"] = {k: ("<removed>" if SECRET_KEY.search(k) else tasklog.scrub(str(v)))
                   for k, v in cfg["conf"].items()}
    return out


def _drop(opts: list, names) -> list:
    return [(o, v) for o, v in opts if o not in names]


def apply(args: list[str], settings: dict, defaults: dict | None = None) -> tuple[list, dict]:
    """Return spark-submit's arguments with the settings applied, and the environment
    variables to add. Everything else in the command line is left as it is.

    A size is written as its dedicated flag (which wins over --conf), anything else as
    `--conf key=value`. In local mode `executor.*` sizes are applied to the driver.

    Raises:
        SubmitError: a path that spark-submit has no place for.
    """
    if not settings:
        return list(args), {}
    sub = parse(args)
    local = master_kind(effective(sub, defaults).get("spark.master")) == "local"
    flag_of = {v: k for k, v in FLAGS.items()}
    opts, confs, env = list(sub.opts), dict(sub.confs), {}
    for path, value in settings.items():
        if path.startswith("env."):
            name = path[4:]
            env[name] = str(value)
            confs[f"spark.executorEnv.{name}"] = str(value)
            continue
        if path.startswith("conf."):
            key = path[5:]
        elif path in PATHS:
            key = PATHS[path]
            if local and key.startswith("spark.executor.") and key.endswith("memory"):
                key = "spark.driver.memory"
        else:
            raise SubmitError(f"setting '{path}' has no place in a spark-submit command line")
        if key in flag_of:
            opts = _drop(opts, {flag_of[key]}) + [(flag_of[key], str(value))]
            confs.pop(key, None)
        else:
            confs[key] = str(value)
    flat = [x for o, v in opts for x in ((o,) if v is None else (o, v))]
    for key, value in confs.items():
        flat += ["--conf", f"{key}={value}"]
    return flat + sub.resource, env


# ---------------------------------------------------------------- running it

def identity(job: str | None, context=None, env=None, **given) -> core.RunIdentity:
    """Build the RunIdentity of the running task: from an Airflow context if given, else
    from the AIRFLOW_CTX_* variables Airflow sets for a BashOperator, else from `given`
    (workflow_id, task_id, run_key, attempt)."""
    env = os.environ if env is None else env
    ti = (context or {}).get("ti")
    workflow = _first(given.get("workflow_id"), getattr(ti, "dag_id", None),
                      env.get("AIRFLOW_CTX_DAG_ID"))
    task = _first(given.get("task_id"), getattr(ti, "task_id", None),
                  env.get("AIRFLOW_CTX_TASK_ID"))
    run_key = _first(given.get("run_key"), (context or {}).get("run_id"),
                     env.get("AIRFLOW_CTX_DAG_RUN_ID"))
    attempt = _first(given.get("attempt"), getattr(ti, "try_number", None),
                     env.get("AIRFLOW_CTX_TRY_NUMBER"), 1)
    map_index = _first(getattr(ti, "map_index", None), env.get("AIRFLOW_CTX_MAP_INDEX"), -1)
    name = re.sub(r"\s+", "_", job or task or "spark-submit")
    return core.RunIdentity(
        job=name, run_key=run_key, attempt=int(attempt), job_type="spark",
        scheduler=config.SCHEDULER, workflow_id=workflow or "", task_id=task or name,
        map_index=int(map_index))


def _file_guards(run: core.RunIdentity) -> bool:
    """True when the declarations file, readable without the ledger, asks for this task's
    output to be verified or guards its appends. Such a task is not submitted blind."""
    try:
        import yaml
        for job in (yaml.safe_load(config.OUTPUTS_FILE.read_text()) or {}).get("jobs") or []:
            if (job.get("workflow_id") or "") == run.workflow_id \
                    and job.get("task_id") == run.task_id:
                return any("verify" in o or o.get("write_mode") == "append"
                           for o in job.get("outputs") or [])
    except FileNotFoundError:
        return False
    except Exception:                          # noqa: BLE001 - unreadable: do not guess
        return True
    return False


def use_task_log() -> None:
    """The wrapper's evidence is the task log: set the collector, and the log directory
    from Airflow's own settings when none was given."""
    if config.SPARK_COLLECTOR == "kubernetes":
        config.SPARK_COLLECTOR = "airflow_log"
    if not config.AIRFLOW_LOG_DIR and config.AIRFLOW_LOG_SOURCE == "dir":
        config.AIRFLOW_LOG_DIR = (os.environ.get("AIRFLOW__LOGGING__BASE_LOG_FOLDER")
                                  or _airflow_log_dir() or "")


def _airflow_log_dir() -> str | None:
    """Airflow's log directory, read from its settings file.

    Not `import airflow`: inside a task the metadata database is refused, so the import
    fails half way and leaves the process unable to import what comes after it.
    """
    home = os.path.expanduser(os.environ.get("AIRFLOW_HOME") or "~/airflow")
    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read(os.environ.get("AIRFLOW_CONFIG") or os.path.join(home, "airflow.cfg"))
        folder = parser.get("logging", "base_log_folder", fallback=None)
    except (OSError, UnicodeError, configparser.Error):
        folder = None
    folder = os.path.expanduser(os.path.expandvars(folder or os.path.join(home, "logs")))
    return folder if os.path.isdir(folder) else None


@dataclass
class Result:
    """What one spark-submit run came to."""
    rc: int | None
    seconds: int
    settings: dict
    command: list
    app_id: str | None = None

    @property
    def ok(self) -> bool:
        return self.rc == 0


def _emit(line: str) -> None:
    print(line, flush=True)


def _interesting(line: str) -> bool:
    """Keep what the collector reads: not INFO noise, except commits and the app id."""
    from remediator.jobtypes.spark import collector
    return (not NOISE.match(line) or bool(APP_ID.search(line))
            or any(rx.search(line) for rx, _ in collector.COMMIT_START)
            or bool(collector.COMMIT_END_RE.search(line)))


def _history(name: str, app_id: str | None, tail: str, url: str, emit, verified=False) -> dict | None:
    """Read the History Server's record of the run and put it in the log. Never raises."""
    from remediator.jobtypes.spark import collector
    if not app_id:
        return
    keep = config.HISTORY_URL
    config.HISTORY_URL = url.rstrip("/")
    try:
        writes = None
        if verified and config.WRITE_EVIDENCE == "on":
            # Read declared targets after the wait for the final event log.
            writes = collector.write_signals(app_id, tail, early=True)
        hist = collector.history_signals(app_id)
        if not verified and config.WRITE_EVIDENCE == "on":
            writes = collector.write_signals(app_id, tail)
    except Exception as exc:                   # noqa: BLE001
        emit(f"spark-submit {name}: history unreadable ({type(exc).__name__})")
        return
    finally:
        config.HISTORY_URL = keep
    for stage in hist["failed_stages"]:
        stage["failure_reason"] = tasklog.scrub(stage.get("failure_reason") or "") or None
    emit(f"spark-submit {name}: history {json.dumps({**hist, 'sql_ops': hist['sql_ops'][:50]})}")
    if writes:
        emit(f"spark-submit {name}: writes {json.dumps(writes)}")
    return {**hist, "write_evidence": writes}


def _launcher(folder: str, program: str, cmd_args: list, target: str, extra: dict) -> list:
    """For a local .py application, run it through observed_append.py, which puts this
    submission's request id on the job's append to `target`. Other submissions are left as
    they are: the job sets snapshot-property.jr-request itself."""
    resource = parse(cmd_args).resource
    if not (pathlib.Path(program).name == "spark-submit" and resource
            and resource[0].endswith(".py") and pathlib.Path(resource[0]).is_file()):
        return cmd_args
    extra["JR_OBSERVATION_FILE"] = str(pathlib.Path(folder) / "append.jsonl")
    extra["JR_OBSERVATION_TARGET"] = target
    # Preserve Spark's default application name and the driver's import path.
    script = pathlib.Path(folder) / pathlib.Path(resource[0]).name
    script.write_bytes(pathlib.Path(__file__).with_name("observed_append.py").read_bytes())
    return [*cmd_args[:-len(resource)], str(script), *resource]


def submit(job: str | None, args: list[str], context=None, *, spark_submit: str | None = None,
           history_url: str | None = None, echo: bool = True, env=None, run=None,
           emit=_emit, verification=None, expected_rows=None, input_rows=None,
           variables=None, **given) -> Result:
    """Run spark-submit with the remediator's settings applied for this job and attempt.

    Named submissions need a readable ledger for output declarations. Check Result.ok for
    driver and output failures.

    Args:
        job: the job's name, as in config/job_outputs.yaml (default: the task id).
        args: spark-submit's arguments, after the program name.
        context: the Airflow context (`get_current_context()`); without it the
            AIRFLOW_CTX_* variables are read, which Airflow sets for a BashOperator.
        spark_submit: the program (default: $SPARK_SUBMIT, else `spark-submit`).
        history_url: a Spark REST base URL (a History Server's `…/api/v1`) to read after
            the run (default: REMEDIATOR_HISTORY_URL if it is set explicitly).
        echo: also print the driver's own output as it comes.
        env: the environment of spark-submit (default: this process's).
        run: a core.RunIdentity, instead of reading one.
        emit: where log lines go (default: print, which an Airflow task logs).
        verification: optional final append contract (docs/verification.md).
        variables: {name: value} for the placeholders of a `verify:` declaration, beyond
            those the run itself gives (ds, run_id, conf.*, params.*).
        expected_rows: independent post-filter count for a declared Iceberg append.
        input_rows: the row count of the complete input, measured before this run
            (default: REMEDIATOR_INPUT_ROWS if set). It is written into the task log
            for the judgment of a failure (remediator/input_size.py); nothing else uses it.
        **given: workflow_id, task_id, run_key, attempt, for a run not under Airflow.

    Returns:
        The Result: exit code (None if spark-submit could not be started), seconds, the
        settings applied and the command that ran.
    """
    use_task_log()
    run = run or identity(job, context, **given)
    name = run.job
    declarations = []
    by_declaration = False
    if verification is None and run.identified:
        try:
            by_declaration = checks.declared_verification(run)
        except Exception:                      # noqa: BLE001 - overrides_for says why
            pass
    verifying = verification is not None or by_declaration
    if expected_rows is not None and (type(expected_rows) is not int or expected_rows < 0
                                      or verifying or not run.identified):
        raise checks.ContractRequired("expected_rows needs a named ordinary load and nonnegative count")
    try:
        settings = (core.overrides_for(run, log=emit, verifying=True) if verifying
                    else core.overrides_for(run, log=emit, declarations=declarations))
    except checks.ContractRequired:
        raise
    except Exception as exc:                   # noqa: BLE001
        if verifying or (run.identified and (config.STRICT or _file_guards(run))):
            raise checks.ContractRequired("submission held: output declarations unavailable") from exc
        emit(f"remediator: could not read overrides, submitting as given "
             f"({type(exc).__name__}: {exc})")
        settings = {}
    guarded = any(o.get("write_mode") == "append" for o in declarations)
    if expected_rows is not None and not guarded:
        raise checks.ContractRequired("expected_rows requires an append declaration")
    try:
        cmd_args, extra = apply(args, settings)
    except SubmitError as exc:
        emit(f"remediator: {exc}; submitting as given")
        settings, (cmd_args, extra) = {}, (list(args), {})
    program = spark_submit or os.environ.get("SPARK_SUBMIT") or "spark-submit"
    cfg = redact(config_of(parse(cmd_args)))
    count = input_size.valid(input_rows if input_rows is not None
                             else (env or os.environ).get("REMEDIATOR_INPUT_ROWS"))
    if count is not None:
        emit(f"spark-submit {name}: {input_size.KEY}={count}")
    emit(f"spark-submit {name}: conf {json.dumps(cfg, sort_keys=True)}")
    with closing(checks.Reader()) as reader, ExitStack() as scratch:
        batch_path = observation_path = None
        proof = None
        if verifying:
            try:
                proof = checks.prepare(
                    run, verification, cfg.get("deploy_mode"), reader,
                    declarations_of.variables(run, context, env, variables)
                    if by_declaration else None)
                extra["JR_REQUEST"] = proof["request"]
                if checks.atomic_batch.is_atomic(proof):
                    folder = scratch.enter_context(tempfile.TemporaryDirectory())
                    batch_path = extra["JR_RESULT_FILE"] = os.path.join(folder, "result.json")
                elif by_declaration:
                    # What the job needs to know about this run, without new arguments
                    extra["JR_TARGET"] = proof["contract"]["target"]
                    extra["JR_INPUT_VERSION"] = proof["contract"]["version"] or "-"
                    folder = scratch.enter_context(tempfile.TemporaryDirectory())
                    cmd_args = _launcher(folder, program, cmd_args, extra["JR_TARGET"], extra)
                    emit(f"remediator: verifying this run's output in {extra['JR_TARGET']}")
            except checks.ContractRequired:
                raise
            except Exception as exc:
                why = (str(exc) if isinstance(exc, declarations_of.Held) else
                       f"{type(exc).__name__}: check the ledger and catalog settings "
                       "(`remediator doctor --task`)")
                emit(f"remediator: output unverified, submission held: {why}")
                emit(f"spark-submit {name}: rc=1 0s")
                core.record_attempt(run, settings, succeeded=False, log=emit)
                return Result(1, 0, settings, [])
        if guarded:
            try:
                declared = checks.begin_declared(run, declarations, expected_rows, cfg.get("deploy_mode"))
            except checks.DeclarationHeld as exc:
                emit(f"remediator: submission held ({exc})")
                core.record_attempt(run, settings, succeeded=False, log=emit)
                raise
            extra["JR_REQUEST"] = declared["request"]
            if expected_rows is None:
                folder = scratch.enter_context(tempfile.TemporaryDirectory())
                cmd_args = _launcher(folder, program, cmd_args, declared["contract"]["target"],
                                     extra)
                if "JR_OBSERVATION_FILE" in extra:
                    observation_path = pathlib.Path(extra["JR_OBSERVATION_FILE"])
        command = [program, *cmd_args]
        emit(f"spark-submit {name}: running {shlex.join(command[:1] + _safe(cmd_args))}")
        started, kept, rc = time.monotonic(), collections.deque(maxlen=KEEP_LINES), None
        proc = None
        try:
            proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, errors="replace", bufsize=1,
                                    env={**(os.environ if env is None else env), **extra})
            for line in proc.stdout:
                line = line.rstrip("\n")
                if echo:
                    emit(line)
                if line and _interesting(line):
                    kept.append(line[:LINE_MAX - len(PREFIX)])
            rc = proc.wait()
        except OSError as exc:
            emit(f"spark-submit {name}: could not start {program}: {exc}")
        finally:
            if proc is not None and proc.poll() is None:       # the task was killed
                proc.terminate()
        seconds = int(time.monotonic() - started)
        tail = "\n".join(kept)
        for line in kept:
            emit(PREFIX + tasklog.scrub(line))
        app = APP_ID.search(tail)
        if observation_path is not None:
            checks.collect_observation(declared, observation_path, set(APP_ID.findall(tail)))
            if not app and declared.get("observation"):
                app = APP_ID.fullmatch(declared["observation"]["app"])
        url = history_url or config.get("REMEDIATOR_HISTORY_URL")
        history = None
        if url:
            history = _history(name, app.group(1) if app else None, tail, url, emit, guarded or bool(proof))
        if proof:
            ids = set(APP_ID.findall(tail))
            try:
                rc = checks.finish(run, proof, ids.pop() if len(ids) == 1 else None, rc, emit,
                                   tail.splitlines(), history, reader, batch_path)
            except Exception as exc:
                emit(f"remediator: output unverified ({type(exc).__name__})")
                rc = 1
        elif guarded:
            ids = set(APP_ID.findall(tail))
            if not ids and app:
                ids.add(app.group(1))
            rc = checks.check_declared(run, declared, ids.pop() if len(ids) == 1 else None,
                                       rc, history, emit)
        emit(f"spark-submit {name}: rc={rc} {seconds}s")
        try:
            core.record_attempt(run, settings, succeeded=rc == 0, log=emit)
        except Exception as exc:                   # noqa: BLE001 - bookkeeping never changes the outcome
            emit(f"remediator: could not record the attempt ({type(exc).__name__}: {exc})")
        return Result(rc, seconds, settings, command, app.group(1) if app else None)


def _safe(args: list[str]) -> list[str]:
    """The arguments with every secret-looking --conf value removed, for the log."""
    out = []
    for a in args:
        key, eq, _ = a.partition("=")
        out.append(f"{key}=<removed>" if eq and SECRET_KEY.search(key) else a)
    return out


ARGS_MARK = "remediator spark-args"


def args_main(argv: list[str], out=None, err=None) -> int:
    """`remediator spark-args`: print the settings to put on spark-submit's command line.

    For a task that must keep calling `spark-submit` itself (a BashOperator whose command is
    not the task's to change): the same overrides the wrapper applies, as arguments, for
    `$(remediator spark-args --job J)` placed right before the application file, after the
    task's own options (spark-submit takes the last of a repeated option).

    The attempt is recorded when this runs. A success is not: only the wrapper sees the exit
    code, so a setting that fixed the job is not kept for later runs. A ledger that cannot be
    read prints nothing and never stops the job. A line saying what was done goes to stderr
    (into the task log, where the Airflow policy looks for it).
    """
    import argparse
    out, err = out or sys.stdout, err or sys.stderr
    ap = argparse.ArgumentParser(
        prog="remediator spark-args",
        description="Print the spark-submit options the remediator has for this job and attempt.")
    ap.add_argument("--job", help="job name (default: the task id)")
    ap.add_argument("--master", help="the master the job submits to, so that `executor.*` "
                                     "settings of a local[N] job go to its driver")
    ap.add_argument("--workflow-id")
    ap.add_argument("--task-id")
    ap.add_argument("--run-id")
    ap.add_argument("--try-number", type=int)
    a = ap.parse_args(argv)
    use_task_log()
    run = identity(a.job, None, workflow_id=a.workflow_id, task_id=a.task_id, run_key=a.run_id,
                   attempt=a.try_number)
    note = lambda text: print(f"{ARGS_MARK} {run.job}: {text}", file=err, flush=True)   # noqa: E731
    try:
        settings = core.overrides_for(run, log=lambda m: print(f"{ARGS_MARK} {run.job}: {m}",
                                                               file=err, flush=True))
    except Exception as exc:                   # noqa: BLE001
        note(f"could not read overrides, none applied ({type(exc).__name__}: {exc})")
        return 0
    given = ["--master", a.master] if a.master else []
    try:
        flat, env = apply(given, settings)
    except SubmitError as exc:
        note(f"{exc}; none applied")
        return 0
    flat = flat[len(given):]
    note(f"applied {json.dumps(settings, sort_keys=True)}" if settings else "no override")
    if env:
        note(f"environment settings {sorted(env)} cannot be passed as arguments; not applied")
    print(shlex.join(flat), file=out)
    return 0


def main(argv: list[str]) -> int:
    """`remediator spark-submit`: run spark-submit, return its exit code."""
    import argparse
    ap = argparse.ArgumentParser(
        prog="remediator spark-submit",
        description="Run spark-submit with the remediator's settings for this job and "
                    "attempt applied, and write what the remediator reads into the task "
                    "log. Put spark-submit's own arguments after --.")
    ap.add_argument("--job", help="job name (default: the task id)")
    ap.add_argument("--spark-submit", help="the program (default: $SPARK_SUBMIT, "
                                           "else spark-submit)")
    ap.add_argument("--history-url", help="Spark REST base URL to read after the run "
                                          "(default: REMEDIATOR_HISTORY_URL if set)")
    ap.add_argument("--no-echo", action="store_true", help="do not print the driver's output")
    ap.add_argument("--input-rows", type=int, help="rows of the complete input, counted before "
                    "the run (default: REMEDIATOR_INPUT_ROWS)")
    ap.add_argument("--var", action="append", default=[], metavar="NAME=VALUE",
                    help="a value for a placeholder of a `verify:` declaration, such as "
                         "conf.day={{ dag_run.conf['day'] }} (repeatable)")
    ap.add_argument("--workflow-id", help="dag_id, outside Airflow's own variables")
    ap.add_argument("--task-id")
    ap.add_argument("--run-id")
    ap.add_argument("--try-number", type=int)
    ap.add_argument("args", nargs=argparse.REMAINDER)
    a = ap.parse_args(argv)
    rest = a.args[1:] if a.args[:1] == ["--"] else a.args
    if not rest:
        ap.error("give spark-submit's arguments after --")
    pairs = [v.partition("=") for v in a.var]
    if not all(name and eq for name, eq, _ in pairs):
        ap.error("--var takes NAME=VALUE")
    res = submit(a.job, rest, spark_submit=a.spark_submit, history_url=a.history_url,
                 echo=not a.no_echo, input_rows=a.input_rows, workflow_id=a.workflow_id, task_id=a.task_id,
                 run_key=a.run_id, attempt=a.try_number,
                 variables={name: value for name, _, value in pairs})
    return 1 if res.rc is None else res.rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
