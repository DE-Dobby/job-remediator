"""Settings. Each one is read from the environment, then from .env, then falls back to
the value the local k3d stack uses. <repo> below is the checkout the package runs from;
for a package installed with pip it is the working directory.

    REMEDIATOR_SPARK_COLLECTOR   where a Spark failure's evidence is read: 'kubernetes'
                              (SparkApplication, pods, History Server) or 'airflow_log'
                              (the Airflow task log of a spark-submit run in a task)
    REMEDIATOR_AIRFLOW_LOG_SOURCE   where Airflow task logs are read: 'dir' (the log
                              directory) or 'api' (Airflow's REST API).
                              REMEDIATOR_SPARK_COLLECTOR=airflow_api is airflow_log with 'api'
    REMEDIATOR_AIRFLOW_LOG_DIR   Airflow's task log directory, for source 'dir'
    REMEDIATOR_AIRFLOW_API_URL   Airflow's base URL, for source 'api'; _TIMEOUT_S per
                              request, _MAX_PAGES of one log. Its credentials are read
                              from the process environment only (jobtypes/airflow_api.py)
    REMEDIATOR_KUBE_AUTH      how the cluster is reached (remediator/kube.py): 'kubeconfig',
                              'in_cluster' (the pod's service account) or 'auto'
                              (default): the kubeconfig when there is one, else in_cluster
    REMEDIATOR_KUBE_CONFIG    path of the kubeconfig file; empty means the client's own
                              default ($KUBECONFIG, then ~/.kube/config)
    REMEDIATOR_KUBE_CONTEXT   context of that file; empty means its current one
    REMEDIATOR_KUBE_CLUSTER   the name the cluster has in the ledger (a unit is cluster,
                              namespace, uid); default: the context, or 'default'. Set it
                              where there is no context (in_cluster), and keep it when
                              the context is renamed
    REMEDIATOR_KUBE_TIMEOUT_S seconds one request to the API server may take
    REMEDIATOR_NAMESPACE      namespace the jobs run in; several, comma separated, when
                              jobs run in more than one. Each attempt is looked for in
                              all of them; the first is where the DAGs here submit
    REMEDIATOR_KUBE_NAME_FALLBACK   'on' (default): an attempt that has no
                              SparkApplication with the remediator's labels is looked
                              for by name prefix among those that carry none; anything
                              else: by label only
    REMEDIATOR_UNIT_RETENTION_DAYS  `remediator cleanup` deletes the SparkApplications
                              and pods of attempts that ended this many days ago and
                              are done with (docs/kubernetes.md)
    REMEDIATOR_HISTORY_URL    Spark History Server REST base URL
    REMEDIATOR_DB_HOST / _PORT / _NAME / _USER / _PASSWORD   the ops database
    REMEDIATOR_DB_DSN         the ops database as one libpq connection string or URL;
                              when set, the five settings above are not used
    REMEDIATOR_DB_CONNECT_TIMEOUT_S   how long to wait for a connection to it
    REMEDIATOR_MAX_TRIES      attempts per run, the first one included
    REMEDIATOR_MAX_ASIS_RETRIES   re-runs without any change (retry, retry_after) per run
    REMEDIATOR_NODE_HEADROOM_MB   node memory left to the system
    REMEDIATOR_OVERRIDE_TTL_DAYS  days after which a kept override is re-tested with one
                              step back toward the job's original value; 0: never
    REMEDIATOR_STEPDOWN_AFTER_RUNS  runs in a row that must complete with a kept override
                              before it is re-tested ahead of that; 0: never
    REMEDIATOR_ENV_FILE       path of the .env file (default: <repo>/.env)
    REMEDIATOR_RECOVER_FOR    how long to keep a marked task alive past its retries while
                              the cause is transient, e.g. 3h; empty (the default): off
    REMEDIATOR_SCHEDULER      name of this scheduler deployment, e.g. airflow:prod-a
    REMEDIATOR_ENV            'reproduction' or 'production'; outcomes are counted apart
    REMEDIATOR_OBSERVE_WINDOW_S   how long after a decision "no result" becomes final
    REMEDIATOR_INCIDENT_WINDOW_S  how far back commit conflicts on one table are grouped
    REMEDIATOR_RESOURCE_WINDOW_S  how long after its last failure a file or address that
                              keeps failing tasks is still the same incident
    REMEDIATOR_RECURRENCE_WINDOW_S  how far back earlier runs of a job that failed the
                              same way are counted
    REMEDIATOR_MAX_RECURRENCES    that many earlier runs in the window, and an as-is
                              re-run is no longer tried: the failure is escalated
    REMEDIATOR_HANG_IDLE_S    a job that ran past its deadline is hung, not slow, when no
                              task finished for this long
    REMEDIATOR_DBT_STATE_DIR  where `remediator dbt` keeps each attempt's run_results.json;
                              default: `remediator/` in the dbt project's target path
    REMEDIATOR_DBT_RESUME     'off': a retried `remediator dbt` task runs the whole command
    REMEDIATOR_DBT_BIN        the dbt executable `remediator dbt` starts (default: dbt)
    REMEDIATOR_STRICT         'on': hold for a person every failure that cannot be shown
                              safe to re-run, as versions up to 0.1 did. Default off:
                              without evidence against a re-run, the task's own retry
                              settings decide
    REMEDIATOR_RERUN_UNKNOWN  what a rule does with a re-run of a job whose outputs are
                              not declared (re-run safety 'unknown'): 'escalate'
                              (default; 'hold' means the same) leaves it for a human
                              like a job declared rerun_safe=no, 'allow' re-runs it.
                              The same hold applies when the declaration cannot be
                              read, when judging fails, and when the failure cannot be
                              queued for the side judge: no run is made that nobody
                              chose
    REMEDIATOR_NO_WRITE_ERRORS    error types, comma separated, that the owner states end
                              an attempt before anything is written; such a failure is
                              re-run even when the outputs are not re-run safe
    REMEDIATOR_FINAL_RECEIPTS     optional trusted rejection directory (docs/verification.md)
    REMEDIATOR_WRITE_EVIDENCE     'on' (default): a job that started is read for whether it
                              had reached its write; anything else: only a job that
                              never started counts as having written nothing. Per job:
                              `write_evidence: "off"` on an output (config/job_outputs.yaml)
    REMEDIATOR_HISTORY_WAIT_S     how long a failed job's event log is waited for in the
                              History Server before what the job wrote counts as unknown
    REMEDIATOR_COMMIT_CHECK_<NAME>    the command behind an output's commit_check
                              `<name>` (docs/rerun-safety.md); _TIMEOUT_S for one run
    REMEDIATOR_ICEBERG_CLOCK_SKEW_S   for the built-in commit_check `iceberg`: how far a
                              snapshot's time may be off the attempt's start and end.
                              Its catalogs are PyIceberg's own settings
                              (PYICEBERG_CATALOG__<NAME>__URI, ...), read from the
                              process environment or .pyiceberg.yaml, never from .env
    REMEDIATOR_POLICY         the Airflow cluster policy (adapters/airflow_policy.py):
                              'off' (default) attaches nothing, 'observe' records what
                              the rules would decide, 'act' follows it
    REMEDIATOR_POLICY_INCLUDE / _EXCLUDE   which tasks it covers besides the DAGs tagged
                              'remediator': comma separated patterns of a dag_id or a
                              dag_id.task_id ('*' is every task); an exclusion wins
    REMEDIATOR_MANAGED_RETRY  tasks that have no retries left (retries=0, or used up)
                              whose re-run the remediator makes itself, by clearing them
                              through the side judge: patterns like _INCLUDE, or the DAG
                              tag `remediator:retry`. Only a re-run the rules and the
                              declared outputs allow; nothing by default
    REMEDIATOR_SPARK_MASTER_UI    a Spark Standalone master's web UI (http://host:8080) to ask
                              what a spark-submit ran with (default: the job's own master host,
                              port 8080; `off` turns it off), _SPARK_EVENT_LOG_DIR a readable
                              event log directory, _SPARK_UI_TIMEOUT_S per request (2)
    REMEDIATOR_POLICY_LOG_WAIT_S   how long a failed task waits for its own failure to
                              appear in its task log before it is left unjudged
    REMEDIATOR_INPUT_ROWS_HOOK  "package.module:function": called as fn(run, context) for the
                              row count of a failed attempt's complete input (or None);
                              read at judgment time, see remediator/input_size.py.
                              REMEDIATOR_INPUT_ROWS: the same count for one
                              `remediator spark-submit` run
    REMEDIATOR_OOM_RETRY_MAX  a memory size with a unit ('8g'): after a confirmed
                              out-of-memory failure of a run with output verification,
                              retry once with more memory, never above this; unset
                              (default) changes nothing (docs/oom-retry.md)
    REMEDIATOR_JUDGE_MODE     'sync' (default): a failed task is judged inside its retry
                              policy; 'async': the task queues its failure and fails at
                              once, and `remediator judge-pending` judges and re-runs it
                              (remediator/sidejudge.py)
    REMEDIATOR_SIDE_JUDGE_INTERVAL_S   how long `judge-pending --loop` sleeps when nothing
                              is due; _MAX_TRIES: how often one queued failure is tried
                              before it is given up
    REMEDIATOR_ADVICE         'on': an escalated or unknown failure gets a short cause
                              and next step from a chat model (remediator/advice.py),
                              a suggestion only; default 'off'. _URL (an OpenAI-compatible
                              base URL), _MODEL, _TIMEOUT_S, _MAX_CHARS (evidence sent).
                              Its key, REMEDIATOR_ADVICE_API_KEY, is read from the process
                              environment only
    REMEDIATOR_OUTPUTS_FILE   declared write targets (default: <repo>/config/job_outputs.yaml)
    REMEDIATOR_BUDGET_RERUNS_PER_HOUR / _PER_DAY   most automatic re-runs (adjust, retry,
                              retry_after) the ledger may decide per hour / per day, all
                              DAGs together; 0: no limit. Defaults 30 / 200
    REMEDIATOR_BUDGET_DAG_RERUNS_PER_HOUR / _PER_DAY   the same for one DAG: 6 / 20
    REMEDIATOR_BUDGET_MEMORY_MB_PER_HOUR   most memory, summed over the memory settings an
                              'adjust' raised in one hour; 0: no limit. Default 65536
    REMEDIATOR_TRIP_JOBS / _WINDOW_S / _PAUSE_S   that many distinct jobs failing within the
                              window pauses every automatic re-run (an incident) for the
                              pause's length; _JOBS 0 turns the trip off. Defaults 10 / 300 /
                              3600 (docs/safety-limits.md)
    REMEDIATOR_MODEL          the small classifier: off (default) | shadow | suggest | auto.
                              shadow and above score and store; suggest and auto are the
                              highest mode its policy row (remediator policy) may act in
                              (docs/judges.md). Any other word is off
    REMEDIATOR_NOTIFY         extra notification channels, comma separated: slack, webhook
                              (the log channel is always on). URLs and the signing secret are
                              read from the process environment only (remediator/notify.py,
                              docs/notify.md)
    REMEDIATOR_PROMOTE_MIN_N  minimum decisions for auto replay (default 50).
                              Zero unsafe allows required. _MAX_UNSAFE is obsolete.
    REMEDIATOR_MODEL_DIR / _MIN_OUTCOMES   where its file is kept; data needed per type
    REMEDIATOR_JEV_MODEL / _ENDPOINT / _TIMEOUT_S   the Jev judge (shadow scoring)
    REMEDIATOR_JUDGES         shadow judges, comma list from: jev, llm (default: jev)
    REMEDIATOR_LLM_URL / _MODEL / _SCORE / _TIMEOUT_S / _SEED   the local language-model
                              judge (docs/judges.md): an Ollama-style server (default
                              http://127.0.0.1:11434), a model tag, 'logprob' (default) or
                              'selfreport', a time limit per call, a fixed seed
    REMEDIATOR_JEV_EVAL       the Jev evaluation set (default: <repo>/private/jev_eval.json)

The Jev API key is the one exception: it is read from the process environment only
(JEV_API_KEY), never from .env. Without it nothing is sent to Jev.
"""
from __future__ import annotations

import os
import pathlib

# The checkout this package runs from. Installed with pip there is none, and the
# relative defaults (.env, config/, private/) are looked for in the working directory.
ROOT = pathlib.Path(__file__).resolve().parent.parent
if not (ROOT / "infra" / "sql").is_dir():
    ROOT = pathlib.Path.cwd()


def _dotenv() -> dict[str, str]:
    """Read the .env file into a dict; empty if there is none."""
    path = pathlib.Path(os.environ.get("REMEDIATOR_ENV_FILE") or ROOT / ".env")
    if not path.is_file():
        return {}
    env = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


def get(name: str, default: str | None = None) -> str | None:
    """Return a setting: environment first, then .env, then the default."""
    if name in os.environ:
        return os.environ[name]
    return _dotenv().get(name, default)


SPARK_COLLECTOR = get("REMEDIATOR_SPARK_COLLECTOR", "kubernetes")
AIRFLOW_LOG_DIR = get("REMEDIATOR_AIRFLOW_LOG_DIR", "")
AIRFLOW_LOG_SOURCE = get("REMEDIATOR_AIRFLOW_LOG_SOURCE", "dir")
AIRFLOW_API_URL = get("REMEDIATOR_AIRFLOW_API_URL", "")
AIRFLOW_API_TIMEOUT_S = float(get("REMEDIATOR_AIRFLOW_API_TIMEOUT_S", "10"))
AIRFLOW_API_MAX_PAGES = int(get("REMEDIATOR_AIRFLOW_API_MAX_PAGES", "50"))
KUBE_AUTH = (get("REMEDIATOR_KUBE_AUTH", "auto") or "auto").strip().lower()
KUBE_CONFIG = get("REMEDIATOR_KUBE_CONFIG", "")
KUBE_CONTEXT = get("REMEDIATOR_KUBE_CONTEXT", "k3d-spark-ar")
KUBE_CLUSTER = get("REMEDIATOR_KUBE_CLUSTER") or KUBE_CONTEXT or "default"
# A judgment runs inside the failed task: a cluster that does not answer must not hold
# it. A judgment that could not read the cluster is not made (errors.SourceUnavailable).
KUBE_TIMEOUT_S = float(get("REMEDIATOR_KUBE_TIMEOUT_S", "10"))
NAMESPACES = tuple(n.strip() for n in (get("REMEDIATOR_NAMESPACE", "spark") or "").split(",")
                   if n.strip()) or ("spark",)
NAMESPACE = NAMESPACES[0]
KUBE_NAME_FALLBACK = (get("REMEDIATOR_KUBE_NAME_FALLBACK", "on") or "on").strip().lower()
# How long the evidence of an attempt that is done with stays on the cluster.
UNIT_RETENTION_DAYS = float(get("REMEDIATOR_UNIT_RETENTION_DAYS", "7"))
HISTORY_URL = get("REMEDIATOR_HISTORY_URL", "http://localhost:18080/api/v1").rstrip("/")
DB_HOST = get("REMEDIATOR_DB_HOST", "localhost")
DB_PORT = int(get("REMEDIATOR_DB_PORT", "15432"))
DB_NAME = get("REMEDIATOR_DB_NAME", "ops")
DB_DSN = get("REMEDIATOR_DB_DSN", "")
# A judgment runs inside the failed task. A ledger that does not answer must not hold
# the task for the operating system's own connect timeout.
DB_CONNECT_TIMEOUT_S = int(get("REMEDIATOR_DB_CONNECT_TIMEOUT_S", "10"))
MAX_TRIES = int(get("REMEDIATOR_MAX_TRIES", "3"))
# The largest memory the one out-of-memory retry may use; empty: off (oom_retry.py).
OOM_RETRY_MAX = (get("REMEDIATOR_OOM_RETRY_MAX", "") or "").strip()
# A re-run that changes nothing can only be justified a few times: after that the cause
# is not transient. A rule's own max_retries overrides this.
MAX_ASIS_RETRIES = int(get("REMEDIATOR_MAX_ASIS_RETRIES", "2"))
# A pod stays Pending forever if its container total exceeds what the largest node can
# hold. This much of that node's allocatable memory is left to the system.
NODE_HEADROOM_MB = int(get("REMEDIATOR_NODE_HEADROOM_MB", "600"))
# A kept override is not kept for ever: it is re-tested with one step back toward the
# job's original value (core.overrides_for). Placeholders, not measured values.
OVERRIDE_TTL_DAYS = float(get("REMEDIATOR_OVERRIDE_TTL_DAYS", "30"))
STEPDOWN_AFTER_RUNS = int(get("REMEDIATOR_STEPDOWN_AFTER_RUNS", "5"))
# One scheduler deployment. Two deployments writing to one ledger must not share a name.
# How long a task marked safe to re-run keeps being tried after its retries are used up, for
# a transient failure: '90m', '3h'. Empty is off (docs/late-recovery.md)
RECOVER_FOR = get("REMEDIATOR_RECOVER_FOR", "") or ""
SCHEDULER = get("REMEDIATOR_SCHEDULER", "airflow:local")
# The only setup this repo knows is the local stack running reproduction jobs.
ENV = get("REMEDIATOR_ENV", "reproduction")
# Placeholders, not measured values (docs/ontology.md, open questions 8 and 12).
OBSERVE_WINDOW_S = int(get("REMEDIATOR_OBSERVE_WINDOW_S", "21600"))
INCIDENT_WINDOW_S = int(get("REMEDIATOR_INCIDENT_WINDOW_S", "600"))
RESOURCE_WINDOW_S = int(get("REMEDIATOR_RESOURCE_WINDOW_S", "86400"))
# A re-run cap inside one run never stops a job whose every run fails once the same way.
# Placeholders, not measured values.
RECURRENCE_WINDOW_S = int(get("REMEDIATOR_RECURRENCE_WINDOW_S", "86400"))
MAX_RECURRENCES = int(get("REMEDIATOR_MAX_RECURRENCES", "3"))
# A job the scheduler gave up waiting for: this long without a finished task is a stage
# that does not move; less is a job that is slow. A placeholder, not a measured value.
HANG_IDLE_S = int(get("REMEDIATOR_HANG_IDLE_S", "600"))
# `remediator dbt` (dbt_resume.py, docs/dbt.md)
DBT_STATE_DIR = get("REMEDIATOR_DBT_STATE_DIR", "") or None
DBT_RESUME = (get("REMEDIATOR_DBT_RESUME", "on") or "on").strip().lower() not in ("off", "false", "0", "no")
DBT_BIN = get("REMEDIATOR_DBT_BIN", "dbt") or "dbt"
# Re-run safety on the rule path (docs/ontology.md, 2.3). A job nobody declared re-run
# safe is held for a human by default; only the exact word 'allow' re-runs it (the old
# default), so a typo is the safe side. Nothing is assumed write-free by its error type
# unless the owner lists it.
RERUN_UNKNOWN = (get("REMEDIATOR_RERUN_UNKNOWN", "escalate") or "escalate").strip().lower()


# By default a failure the remediator cannot decide, or has no evidence against, keeps the
# task's own retry settings. 'on' holds it for a person instead, as versions up to 0.1 did.
STRICT = (get("REMEDIATOR_STRICT", "off") or "off").strip().lower() in ("on", "true", "1", "yes")


def graph_on() -> bool:
    """True unless REMEDIATOR_GRAPH is the word 'off'."""
    return GRAPH != "off"


def rerun_unknown_allowed() -> bool:
    """True when the owner opted in to re-running jobs whose re-run safety is not known:
    undeclared outputs, a declaration that cannot be read, a judgment that failed."""
    return RERUN_UNKNOWN == "allow"
# The knowledge graph (docs/ontology.md): lineage written and questions asked at judgment
# time. Only the exact word 'off' turns it off. It adds caution and context, never an
# action. Placeholders, not measured values.
GRAPH = (get("REMEDIATOR_GRAPH", "on") or "on").strip().lower()
# How far back failures that reach the same catalog, object store or node are grouped, and
# how many distinct jobs it takes to call an outage widespread.
INFRA_WINDOW_S = int(get("REMEDIATOR_INFRA_WINDOW_S", "600"))
INFRA_MIN_JOBS = int(get("REMEDIATOR_INFRA_MIN_JOBS", "3"))
# The grouping window per kind of resource, in seconds. A node that fails stays in one
# incident for half an hour (on the public Hadoop traces a 24 h window put two faults of
# one machine in one group: same-run pair precision 0.19, 0.51 at 30 min); a catalog or an
# object store is an outage that is over or not within minutes. Any other kind keeps
# INFRA_WINDOW_S. Override one with REMEDIATOR_WINDOW_<KIND>_S. Placeholders measured on
# one dataset, not a rule of nature.
WINDOW_BY_KIND_S = {"node": 1800, "catalog": 600, "object_store": 600}


def window_for(kind: str | None) -> int:
    """The grouping window for one resource kind (node, catalog, object_store, ...)."""
    k = (kind or "").lower()
    env = get(f"REMEDIATOR_WINDOW_{k.upper()}_S", "") if k else ""
    if env:
        return int(env)
    return WINDOW_BY_KIND_S.get(k, INFRA_WINDOW_S)
# When the graph says the cause is shared (an outage on a resource several jobs reach, or
# an upstream that has not delivered), a plain as-is re-run waits this long instead, plus up
# to the jitter so the jobs do not all come back in the same second. The wait is bounded:
# the attempt and as-is caps still apply to every re-run.
GRAPH_WAIT_S = int(get("REMEDIATOR_GRAPH_WAIT_S", "300"))
GRAPH_WAIT_JITTER_S = int(get("REMEDIATOR_GRAPH_WAIT_JITTER_S", "60"))
# Error types whose cause is where the data comes from: a failed upstream run explains them.
UPSTREAM_ERRORS = tuple(c.strip() for c in
                        (get("REMEDIATOR_UPSTREAM_ERRORS", "source_missing") or "").split(",")
                        if c.strip())
NO_WRITE_ERRORS = tuple(c.strip() for c in (get("REMEDIATOR_NO_WRITE_ERRORS", "") or "").split(",")
                        if c.strip())

# What a failed attempt wrote is read from the History Server, which loads an event log
# some seconds after the driver closed it (spark.history.fs.update.interval).
# Only the exact word 'on' reads it, so a typo is the safe side. Turn it off for jobs
# that write outside Spark's writers (docs/rerun-safety.md, Limits).
WRITE_EVIDENCE = (get("REMEDIATOR_WRITE_EVIDENCE", "on") or "on").strip().lower()
HISTORY_WAIT_S = float(get("REMEDIATOR_HISTORY_WAIT_S", "20"))
COMMIT_CHECK_TIMEOUT_S = float(get("REMEDIATOR_COMMIT_CHECK_TIMEOUT_S", "60"))
# A snapshot is stamped by the driver that commits it, the attempt is timed by the
# cluster or the scheduler. A placeholder, not a measured value.
ICEBERG_CLOCK_SKEW_S = float(get("REMEDIATOR_ICEBERG_CLOCK_SKEW_S", "300"))


# The kill switch's budgets (docs/safety-limits.md). Conservative placeholders, not measured
# values: they only stop a storm, a day's normal re-runs stay far below them. 0 is no limit.
BUDGET_RERUNS_PER_HOUR = int(get("REMEDIATOR_BUDGET_RERUNS_PER_HOUR", "30"))
BUDGET_RERUNS_PER_DAY = int(get("REMEDIATOR_BUDGET_RERUNS_PER_DAY", "200"))
BUDGET_DAG_RERUNS_PER_HOUR = int(get("REMEDIATOR_BUDGET_DAG_RERUNS_PER_HOUR", "6"))
BUDGET_DAG_RERUNS_PER_DAY = int(get("REMEDIATOR_BUDGET_DAG_RERUNS_PER_DAY", "20"))
BUDGET_MEMORY_MB_PER_HOUR = int(get("REMEDIATOR_BUDGET_MEMORY_MB_PER_HOUR", "65536"))
TRIP_JOBS = int(get("REMEDIATOR_TRIP_JOBS", "10"))
TRIP_WINDOW_S = int(get("REMEDIATOR_TRIP_WINDOW_S", "300"))
TRIP_PAUSE_S = int(get("REMEDIATOR_TRIP_PAUSE_S", "3600"))


def commit_check_command(name: str) -> str | None:
    """Return the command configured for the commit_check `name`, or None. It comes from
    this process's settings, never from the ledger: REMEDIATOR_COMMIT_CHECK_<NAME>."""
    return get(f"REMEDIATOR_COMMIT_CHECK_{name.upper()}") or None


def _names(value: str | None) -> tuple[str, ...]:
    return tuple(v.strip() for v in (value or "").split(",") if v.strip())


# The Airflow cluster policy. Anything but the exact words 'observe' and 'act' is off,
# so a typo attaches nothing.
POLICY = (get("REMEDIATOR_POLICY", "off") or "off").strip().lower()
POLICY_INCLUDE = _names(get("REMEDIATOR_POLICY_INCLUDE", ""))
POLICY_EXCLUDE = _names(get("REMEDIATOR_POLICY_EXCLUDE", ""))
# Tasks with no retries left whose re-run the remediator makes itself, by clearing them (the
# side judge does it): patterns like POLICY_INCLUDE. Nothing by default.
MANAGED_RETRY = _names(get("REMEDIATOR_MANAGED_RETRY", ""))
POLICY_LOG_WAIT_S = float(get("REMEDIATOR_POLICY_LOG_WAIT_S", "5"))
# Only the exact word 'async' moves judging out of the task, so a typo keeps it inside.
JUDGE_MODE = "async" if (get("REMEDIATOR_JUDGE_MODE", "sync") or "").strip().lower() == "async" \
    else "sync"
SIDE_JUDGE_INTERVAL_S = float(get("REMEDIATOR_SIDE_JUDGE_INTERVAL_S", "15"))
SIDE_JUDGE_MAX_TRIES = int(get("REMEDIATOR_SIDE_JUDGE_MAX_TRIES", "10"))
# Advice on escalation: only the exact word 'on' asks, so a typo sends nothing.
ADVICE = (get("REMEDIATOR_ADVICE", "off") or "off").strip().lower()
ADVICE_URL = get("REMEDIATOR_ADVICE_URL", "") or ""
ADVICE_MODEL = get("REMEDIATOR_ADVICE_MODEL", "") or ""
ADVICE_TIMEOUT_S = float(get("REMEDIATOR_ADVICE_TIMEOUT_S", "10"))
ADVICE_MAX_CHARS = int(get("REMEDIATOR_ADVICE_MAX_CHARS", "3000"))
OUTPUTS_FILE = pathlib.Path(get("REMEDIATOR_OUTPUTS_FILE") or ROOT / "config" / "job_outputs.yaml")

# The small classifier (docs/classifier.md). Off by default; 'shadow' stores its score and
# its features next to Jev's; 'suggest' and 'auto' also let its policy row act, never past
# that word (promotion.mode_cap). Any other word is off.
MODEL = (get("REMEDIATOR_MODEL", "off") or "off").strip().lower()
MODEL_DIR = pathlib.Path(get("REMEDIATOR_MODEL_DIR") or
                         pathlib.Path.home() / ".local" / "share" / "job-remediator" / "model")
# Per error type, before a model is trained or used for it (starting values).
MODEL_MIN_OUTCOMES = int(get("REMEDIATOR_MODEL_MIN_OUTCOMES", "30"))
JEV_MODEL = get("REMEDIATOR_JEV_MODEL", "jev-1.13.0")
JEV_ENDPOINT = get("REMEDIATOR_JEV_ENDPOINT", "https://api.typesafe.ai/v1/systemone")
JEV_TIMEOUT_S = float(get("REMEDIATOR_JEV_TIMEOUT_S", "3"))
# Shadow judges besides the rule: 'jev' (default) and/or 'llm' (a local model, off until a
# model is named). The small classifier has its own switch, REMEDIATOR_MODEL.
JUDGES = tuple(j.strip().lower() for j in (get("REMEDIATOR_JUDGES", "jev") or "").split(",")
               if j.strip())
LLM_URL = get("REMEDIATOR_LLM_URL", "http://127.0.0.1:11434")
LLM_MODEL = get("REMEDIATOR_LLM_MODEL", "")
LLM_SCORE = (get("REMEDIATOR_LLM_SCORE", "logprob") or "logprob").strip().lower()
LLM_TIMEOUT_S = float(get("REMEDIATOR_LLM_TIMEOUT_S", "20"))
LLM_SEED = int(get("REMEDIATOR_LLM_SEED", "7"))
# Labeled pairs built from a ledger. Kept outside the repository (private/ is ignored).
JEV_EVAL_FILE = ROOT / pathlib.Path(get("REMEDIATOR_JEV_EVAL") or "private/jev_eval.json")


def jev_api_key() -> str | None:
    """Return the Jev API key from the process environment, or None. .env is not read."""
    return os.environ.get("JEV_API_KEY") or None


def db_credentials() -> tuple[str, str]:
    """Return the ops database user and password.

    REMEDIATOR_DB_USER / _PASSWORD win; POSTGRES_USER / _PASSWORD are the local stack's.
    """
    user = get("REMEDIATOR_DB_USER") or get("POSTGRES_USER")
    password = get("REMEDIATOR_DB_PASSWORD") or get("POSTGRES_PASSWORD")
    if not user or password is None:
        raise RuntimeError("ops database credentials are not set: export REMEDIATOR_DB_USER "
                           "and REMEDIATOR_DB_PASSWORD, or put POSTGRES_USER and "
                           "POSTGRES_PASSWORD in .env")
    return user, password
