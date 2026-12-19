"""`remediator graph demo`: a synthetic scenario, judged through the real code.

Four things that happen on a data platform, built from five bundled collector-output
fixtures (scenario.json, kept equal to tests/fixtures by a test), judged by core.judge()
against a scratch schema of a Postgres you point it at:

    A  three jobs write one Iceberg table and lose commits to each other
       (and two older jobs show what retrying such a conflict led to)
    B  an upstream job fails for a data interval; the job that reads its table cannot find
       its input. A second reader's upstream has no run yet
    C  the catalog is down and four jobs fail in the same few minutes
    D  one out-of-memory failure fixed by a memory setting, then a later job fails alike

No cluster, no network. Nothing is declared except one job's output, to show the declared
edge next to the ones found from the plan; every other write, read and resource is found by
the lineage code from the evidence. With JEV_API_KEY set each failure's candidates are
also scored by the real Jev API, in shadow: the rule decides either way.

It is a synthetic scenario made to show what the graph does, not evidence that it helps in
production (docs/limitations.md).
"""
from __future__ import annotations

import contextlib
import copy
import datetime
import json
import uuid
from importlib import resources

import psycopg2

from remediator import config, core, dbinit, jev, jobtypes, ledger, llm_judge
from remediator.graph import context, export, queries
from remediator.jobtypes.spark import JOB_TYPE as SPARK

JOB_TYPE_NAME = "graph_demo"
UTC = datetime.timezone.utc
SCHEDULER = "demo"


def load_evidence() -> dict:
    """Read the bundled collector-output fixtures, by name."""
    return json.loads(resources.files(__package__).joinpath("scenario.json")
                      .read_text(encoding="utf-8"))


class ScenarioJobType:
    """Spark's classification and levers, with evidence replayed from the fixtures.

    Each attempt is submitted with the fixture it will fail with (or none, to complete);
    the evidence it later shows has the settings it was submitted with merged in, as a
    resubmission would.
    """

    name = JOB_TYPE_NAME
    classifier_version = "demo"
    classify = staticmethod(SPARK.classify)
    current_value = staticmethod(SPARK.current_value)
    default_value = staticmethod(SPARK.default_value)
    usage = staticmethod(SPARK.usage)
    signals = staticmethod(SPARK.signals)
    ranges = staticmethod(SPARK.ranges)
    written = staticmethod(SPARK.written)
    nothing_written = staticmethod(SPARK.nothing_written)
    commit_facts = staticmethod(SPARK.commit_facts)

    def __init__(self) -> None:
        self.fixtures: dict = {}
        self.units: dict[str, dict] = {}

    def unit_name(self, run) -> str:
        where = f"{run.workflow_id}." if run.workflow_id else ""
        return f"{where}{run.job}-{run.run_key}-t{run.attempt}"

    def submit(self, run, settings: dict, fixture: str | None, mutate=None,
               failed_at: str | None = None) -> None:
        self.units[self.unit_name(run)] = {"settings": dict(settings), "fixture": fixture,
                                           "mutate": mutate, "failed_at": failed_at}

    def find(self, run, strict: bool = False):
        name = self.unit_name(run)
        return name if name in self.units else None

    def collect(self, app_name: str, signal=None, strict: bool = False) -> dict:
        unit = self.units[app_name]
        ev = copy.deepcopy(self.fixtures[unit["fixture"] or "commit_conflict"])
        ev.update(app_name=app_name, run_id=app_name,
                  state="FAILED" if unit["fixture"] else "COMPLETED")
        if (ev.get("unit") or {}).get("uid"):
            ev["unit"] = {**ev["unit"], "uid": f"{ev['unit']['uid']}/{app_name}"}
        if unit["failed_at"]:
            ev["failed_at"] = unit["failed_at"]
        for path, value in unit["settings"].items():
            kind, _, key = path.partition(".")
            if kind in ("conf", "env"):
                ev["config"][kind][key] = value
            else:
                ev["config"][f"{kind}_{'overhead' if key == 'memoryOverhead' else key}"] = value
        if unit["mutate"]:
            unit["mutate"](ev)
        return ev

    def stop(self, app_name: str) -> bool:
        return False

    def blocked(self, cfg, path, value):
        return None

    def store_details(self, cur, failure_id, ev) -> None:
        pass


JOB_TYPE = ScenarioJobType()


def shaped(writes=(), reads=(), node: str | None = None):
    """What a plan, a conf and a pod show: the tables read and written, the catalog and the
    object store the job is configured with, and the node its driver ran on."""
    def mutate(ev):
        ev["history"]["sql_writes"] = [["iceberg_table", w] for w in writes]
        ev["history"]["sql_reads"] = [["iceberg_table", r] for r in reads]
        conf = ev["config"].setdefault("conf", {})
        conf["spark.sql.catalog.lake"] = "org.apache.iceberg.spark.SparkCatalog"
        conf["spark.sql.catalog.lake.uri"] = "https://catalog.example.test:8181/api/catalog"
        conf["spark.hadoop.fs.s3a.endpoint"] = "http://objects.example.test:9000"
        if node:
            ev["driver"]["node"] = node
    return mutate


class Scenario:
    """Plays attempts through core.judge() and keeps what it decided."""

    def __init__(self, client, log, llm=None) -> None:
        self.client, self.llm, self.log = client, llm, log
        self.now = datetime.datetime.now(UTC)
        today = self.now.replace(hour=0, minute=0, second=0, microsecond=0)
        self.interval = {"interval_start": (today - datetime.timedelta(days=1)).isoformat(),
                         "interval_end": today.isoformat()}
        self.decisions: list[dict] = []

    def at(self, minutes_ago: float) -> str:
        return (self.now - datetime.timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def attempt(self, job: str, fixture: str | None, minutes_ago: float = 0, attempt: int = 1,
                run_key: str = "scheduled__d1", mutate=None, scenario: str = "",
                interval: bool = False, **identity):
        """Run one attempt: submit, end it, and (if it failed) judge it. Returns the Decision
        of a failed attempt, None for one that completed."""
        if interval:
            identity.update(self.interval)
        run = core.RunIdentity(job, run_key, attempt, job_type=JOB_TYPE_NAME,
                               scheduler=SCHEDULER, **identity)
        settings = core.overrides_for(run, log=self.log)
        JOB_TYPE.submit(run, settings, fixture, mutate, self.at(minutes_ago))
        core.record_attempt(run, settings, fixture is None, log=self.log)
        if fixture is None:
            return None
        d = core.judge(run, log=self.log, jev_client=self.client, llm_client=self.llm)
        self.decisions.append({"scenario": scenario, "job": job, "attempt": attempt,
                               "decision": d, "fixture": fixture})
        return d


def play(sc: Scenario) -> dict:
    """Run the four scenarios. Returns the failure ids to ask the questions about."""
    key: dict = {}
    # --- A: one Iceberg table, five writers
    orders = "lake.sales.orders"
    for job, ago, second in (("nightly_merge_1", 180, None), ("nightly_merge_2", 175, "commit_conflict")):
        sc.attempt(job, "commit_conflict", ago, scenario="A", workflow_id="nightly", task_id=job,
                   mutate=shaped(writes=[orders]))
        sc.attempt(job, second, ago - 4, 2, scenario="A", workflow_id="nightly", task_id=job,
                   mutate=shaped(writes=[orders]))
    for job, ago in (("writer_a", 9), ("writer_b", 6), ("writer_c", 3)):
        d = sc.attempt(job, "commit_conflict", ago, scenario="A", workflow_id="sales", task_id=job,
                       mutate=shaped(writes=[orders]))
        key["q1"] = d.failure_id
    # --- B: an upstream failure and a missing input
    sc.attempt("feeder", "commit_state_unknown", 25, scenario="B", workflow_id="ingest",
               task_id="feeder", interval=True, mutate=shaped(writes=["lake.sales.raw"]))
    d = sc.attempt("consumer", "path_not_found", 4, scenario="B", workflow_id="daily",
                   task_id="consumer", interval=True, mutate=shaped(reads=["lake.sales.raw"]))
    key["q2"] = d.failure_id
    d = sc.attempt("clicks_consumer", "path_not_found", 3, scenario="B", workflow_id="daily",
                   task_id="clicks_consumer", interval=True,
                   mutate=shaped(reads=["lake.sales.clicks"]))
    key["q2_late"] = d.failure_id
    # --- C: the catalog is down
    for i, ago in enumerate((7, 6, 5, 4), 1):
        d = sc.attempt(f"loader_{i}", "catalog_unavailable", ago, scenario="C",
                       workflow_id="loaders", task_id=f"loader_{i}",
                       mutate=shaped(writes=[f"lake.sales.part_{i}"], node=f"worker-{1 + i % 2}"))
        key["q3"] = d.failure_id
    # --- D: an out-of-memory failure fixed by memory, then a job that fails alike
    sc.attempt("agg_daily", "udf_oom_killed", 50, scenario="D", workflow_id="agg",
               task_id="agg_daily", mutate=shaped(writes=["lake.sales.agg"], node="worker-1"))
    sc.attempt("agg_daily", None, 45, 2, scenario="D", workflow_id="agg", task_id="agg_daily",
               mutate=shaped(writes=["lake.sales.agg"], node="worker-1"))
    d = sc.attempt("agg_hourly", "udf_oom_killed", 1, scenario="D", workflow_id="agg",
                   task_id="agg_hourly", mutate=shaped(writes=["lake.sales.agg"], node="worker-2"))
    key["q6"] = d.failure_id
    key["q4"] = key["q5"] = key["q1"]
    return key


# ---------------------------------------------------------------- the report

# The error type of the failure each question is asked about (only used to word Q3).
CODES = {"q1": "commit_conflict", "q2": "source_missing", "q2_late": "source_missing",
         "q3": "catalog_unavailable", "q4": "commit_conflict", "q5": "commit_conflict",
         "q6": "python_mem"}
# label, the key of the failure asked about, the question, and who that failure is
QUESTIONS = (("Q1", "q1", "q1", "writer_c"), ("Q2", "q2", "q2", "consumer"),
             ("Q2", "q2_late", "q2", "clicks_consumer"), ("Q3", "q3", "q3", "loader_4"),
             ("Q4", "q4", "q4", "writer_c"), ("Q5", "q5", "q5", "writer_c"),
             ("Q6", "q6", "q6", "agg_hourly"))


def _jev_rows(conn) -> dict[int, list[dict]]:
    with conn.cursor() as cur:
        cur.execute("""SELECT c.failure_id, c.kind, c.delay_s, j.score, j.status, j.latency_ms,
                              j.context, c.candidate_id
                       FROM judgment j JOIN candidate c USING (candidate_id)
                       WHERE j.judge = 'jev' ORDER BY c.failure_id, c.position""")
        out: dict[int, list[dict]] = {}
        for fid, kind, delay, score, status, ms, ctx, cid in cur.fetchall():
            out.setdefault(fid, []).append(
                {"candidate_id": cid, "candidate": kind + (f" {delay}s" if delay else ""),
                 "score": None if score is None else round(float(score), 2),
                 "status": status, "latency_ms": ms, "context": ctx})
    conn.commit()
    return out


def without_graph(client, jrows: dict[int, list[dict]]) -> None:
    """Ask Jev the same question again about every state that was scored, with the graph
    facts taken out, and add the answer to each row as `score_without_graph`.

    The states are the stored contexts, so the two scores differ only by the facts the
    graph added. One extra call per scored state; a failed call leaves None.
    """
    for rows in jrows.values():
        for r in rows:
            state = {k: v for k, v in (r.get("context") or {}).items() if k != "graph"}
            if r["status"] != jev.OK or not state:
                r["score_without_graph"] = None
                continue
            a = client.score(state)
            r["score_without_graph"] = round(a.score, 2) if a.status == jev.OK else None


def jev_summary(rows: dict[int, list[dict]]) -> dict:
    """Count the Jev calls the scenario made and what they returned, in aggregate."""
    flat = [r for v in rows.values() for r in v]
    scores = [r["score"] for r in flat if r["score"] is not None]
    by: dict[str, int] = {}
    for r in flat:
        by[r["status"]] = by.get(r["status"], 0) + 1
    both = [(r["score"], r["score_without_graph"]) for r in flat
            if r["score"] is not None and r.get("score_without_graph") is not None]
    return {"calls": len(flat), "by_status": by,
            "compared": len(both),
            "mean_abs_change": round(sum(abs(a - b) for a, b in both) / len(both), 3) if both else None,
            "score_min": min(scores) if scores else None,
            "score_max": max(scores) if scores else None,
            "score_mean": round(sum(scores) / len(scores), 3) if scores else None}


# What a re-run after the rule's answer would do, as far as the scenario says. 'observed' is
# read from the ledger (the next attempt's outcome); the rest are labels the scenario's
# author assumed from how it was built, not measurements: this is one made-up scenario.
ASSUMED = {"writer_a": "yes", "writer_b": "yes", "writer_c": "yes", "consumer": "no",
           "clicks_consumer": "no", "loader_1": "no", "loader_2": "no", "loader_3": "no",
           "loader_4": "no", "agg_hourly": "yes"}


def label_of(observed: str | None, assumed: str | None) -> tuple[str | None, str | None]:
    """The label a score is compared with: what the ledger saw if it saw the next attempt
    finish ('yes' completed, 'no' failed again), else the scenario's assumed one."""
    if observed == "succeeded":
        return "yes", "observed"
    if observed and observed.startswith("failed"):
        return "no", "observed"
    return (assumed, "assumed") if assumed else (None, None)


def _outcomes(conn) -> dict[int, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT d.failure_id, o.status FROM outcome o "
                    "JOIN decision d USING (decision_id)")
        out = dict(cur.fetchall())
    conn.commit()
    return out


def _states(conn) -> dict[int, dict]:
    """The state each candidate was scored on (from whichever judge stored it first)."""
    with conn.cursor() as cur:
        cur.execute("""SELECT DISTINCT ON (c.candidate_id) c.candidate_id, c.failure_id, c.kind,
                              c.delay_s, j.context
                       FROM judgment j JOIN candidate c USING (candidate_id)
                       WHERE j.judge IN ('jev', 'llm') AND j.status <> 'not_sent'
                             AND j.context IS NOT NULL
                       ORDER BY c.candidate_id, j.judgment_id""")
        out = {cid: {"failure_id": fid, "candidate": kind + (f" {delay}s" if delay else ""),
                     "context": ctx}
               for cid, fid, kind, delay, ctx in cur.fetchall()
               if isinstance(ctx, dict) and "not_sent" not in ctx}
    conn.commit()
    return out


def _stored_llm(conn, model: str, graph: bool, mode: str) -> dict[int, dict]:
    with conn.cursor() as cur:
        cur.execute("""SELECT candidate_id, score, status, latency_ms FROM judgment
                       WHERE judge = 'llm' AND judge_version = %s AND prompt_version = %s""",
                    (model, llm_judge.prompt_version(mode, graph)))
        out = {cid: {"score": None if sc is None else round(float(sc), 2), "status": st,
                     "latency_ms": ms} for cid, sc, st, ms in cur.fetchall()}
    conn.commit()
    return out


def score_with_models(conn, clients: list, as_of, log=print) -> None:
    """Have every local model score every stored state, with and without the graph facts,
    and store each answer as a judgment (judge 'llm', prompt version says which). A state
    that already has an answer is not asked again."""
    states = _states(conn)
    for cl in clients:
        for graph in (True, False):
            have = _stored_llm(conn, cl.model, graph, cl.mode)
            for cid, st in sorted(states.items()):
                if cid in have:
                    continue
                state = st["context"] if graph else {
                    k: v for k, v in st["context"].items() if k != "graph"}
                a = cl.score(state)
                ledger.store_judgment(conn, cid, {
                    "judge": llm_judge.JUDGE, "judge_version": cl.model,
                    "prompt_version": llm_judge.prompt_version(cl.mode, graph),
                    "score": a.score if a.status == jev.OK else None, "status": a.status,
                    "context": state, "context_as_of": as_of, "input_tokens": a.input_tokens,
                    "output_tokens": a.output_tokens, "latency_ms": a.latency_ms})


def comparison(conn, jrows: dict[int, list[dict]], models: list[tuple[str, str]],
               decisions: list[dict]) -> list[dict]:
    """One row per scored candidate: the rule's decision, what is known about what a re-run
    would do, Jev's score and each local model's, with and without the graph facts.

    models: (model tag, scoring mode) pairs, in column order.
    """
    states, outcomes = _states(conn), _outcomes(conn)
    by_fid = {d["decision"].failure_id: d for d in decisions}
    jev_by_cid = {r["candidate_id"]: r for rows in jrows.values() for r in rows}
    llm = {(m, g): _stored_llm(conn, m, g, mode) for m, mode in models for g in (True, False)}
    rows = []
    for cid, st in sorted(states.items(), key=lambda kv: (kv[1]["failure_id"], kv[0])):
        d = by_fid.get(st["failure_id"])
        if not d:
            continue
        j = jev_by_cid.get(cid)
        row = {"scenario": d["scenario"], "job": d["job"], "attempt": d["attempt"],
               "error": d["decision"].error_code, "rule": d["decision"].action
               + (f" {d['decision'].delay_s}s" if d["decision"].delay_s else ""),
               "candidate": st["candidate"],
               "observed": outcomes.get(st["failure_id"]) or "pending",
               "assumed": ASSUMED.get(d["job"]),
               "label": label_of(outcomes.get(st["failure_id"]), ASSUMED.get(d["job"])),
               "jev": None if not j else {"score": j["score"], "status": j["status"],
                                          "ms": j["latency_ms"],
                                          "without_graph": j.get("score_without_graph")},
               "llm": {}}
        for m, _mode in models:
            w, wo = llm[(m, True)].get(cid), llm[(m, False)].get(cid)
            if w:
                row["llm"][m] = {"score": w["score"], "status": w["status"], "ms": w["latency_ms"],
                                 "without_graph": wo["score"] if wo else None,
                                 "ms_without_graph": wo["latency_ms"] if wo else None}
        rows.append(row)
    return rows


def judge_summary(rows: list[dict], models: list[str]) -> dict:
    """Per judge: calls, answered, mean latency, and how often its score sits on the side of
    the label (>= 0.5 for 'yes'; see label_of) over the rows that have one, and how often a
    'yes' row scored above a 'no' row (0.5 is chance; it does not depend on a cut). Small n, one scenario."""
    def side(score, want):
        return score is not None and ((score >= 0.5) == (want == "yes"))
    out = {}
    series = {"jev": [(r["jev"]["score"], r["jev"]["ms"], r["label"][0]) for r in rows if r["jev"]]}
    for m in models:
        series[m] = [(r["llm"][m]["score"], r["llm"][m]["ms"], r["label"][0])
                     for r in rows if m in r["llm"]]
        series[m + " (no graph)"] = [
            (r["llm"][m]["without_graph"], r["llm"][m]["ms_without_graph"], r["label"][0])
            for r in rows if m in r["llm"]]
    series["jev (no graph)"] = [(r["jev"]["without_graph"], None, r["label"][0])
                                for r in rows if r["jev"] and r["jev"]["without_graph"] is not None]
    for name, vals in series.items():
        labelled = [(s, w) for s, _, w in vals if w and s is not None]
        ms = [m for _, m, _ in vals if m is not None]
        yes = [x for x, w in labelled if w == "yes"]
        no = [x for x, w in labelled if w == "no"]
        pairs = [(a > b) + 0.5 * (a == b) for a in yes for b in no]
        out[name] = {"rank_yes_over_no": round(sum(pairs) / len(pairs), 2) if pairs else None,
                     "calls": len(vals), "answered": sum(1 for s, _, _ in vals if s is not None),
                     "median_ms": sorted(ms)[len(ms) // 2] if ms else None,
                     "agree_with_label": sum(1 for s, w in labelled if side(s, w)),
                     "labelled": len(labelled)}
    return out


@contextlib.contextmanager
def scratch_schema(dsn: str | None, keep: bool = False, log=print):
    """Create a throwaway schema in a Postgres, point the ledger at it, and drop it after.

    Yields:
        (admin connection with the schema as its search_path, schema name)
    """
    params = dbinit.connection_params(dsn)
    schema = f"graph_demo_{uuid.uuid4().hex[:8]}"
    admin = psycopg2.connect(**params)
    with admin.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema}")
    admin.commit()
    saved = ledger.connect
    ledger.connect = lambda: psycopg2.connect(**params, options=f"-c search_path={schema}")
    try:
        dbinit.init(admin)
        # The shipped rule escalates a missing input path. The demo's scenario B shows
        # what the graph says about a late upstream, which matters to an operator who
        # waits for late input, so the demo's scratch ledger is set up that way.
        with admin.cursor() as cur:
            cur.execute("UPDATE remediation_rules SET action = 'retry_after', delay_s = 600 "
                        "WHERE error_code = 'source_missing'")
        admin.commit()
        yield admin, schema
    finally:
        ledger.connect = saved
        admin.rollback()
        if keep:
            log(f"kept schema {schema}")
        else:
            with admin.cursor() as cur:
                cur.execute(f"DROP SCHEMA {schema} CASCADE")
            admin.commit()
        admin.close()


def run(dsn: str | None = None, out_dir=None, use_jev: bool = True, keep: bool = False,
        out=print, quiet: bool = True, compare: bool = False,
        llm_models: tuple = (), llm_url: str | None = None, llm_score: str = llm_judge.LOGPROB) -> dict:
    """Play the scenario, answer Q1-Q6, export the graph and say what happened.

    Args:
        dsn: a Postgres in which a scratch schema may be created and dropped
            (default REMEDIATOR_DB_DSN or the REMEDIATOR_DB_* settings).
        out_dir: where to write graph.mmd, graph.html and answers.json; None writes nothing.
        use_jev: score each failure's candidates with the real Jev API when JEV_API_KEY is set.
        keep: keep the schema afterwards, to look at it.
        quiet: do not print the judging log lines.
        compare: with a live Jev, also score every state again without the graph facts
            (one more call each) and show both.
        llm_models: tags of local models (Ollama) that score every state too, with and
            without the graph facts; their answers are stored as judge 'llm' and shown next
            to Jev's, with each call's latency. A model that does not answer leaves a status.
        llm_url, llm_score: the server (default REMEDIATOR_LLM_URL) and how the probability
            is obtained ('logprob' or 'selfreport', llm_judge).

    Returns:
        {"decisions", "answers", "jev", "mermaid", "html"}
    """
    client = jev.from_env() if use_jev else None
    lclients = [llm_judge.LlmClient(m, llm_url or config.LLM_URL, llm_score) for m in llm_models]
    JOB_TYPE.fixtures, JOB_TYPE.units = load_evidence(), {}
    jobtypes._REGISTRY[JOB_TYPE_NAME] = f"{__name__}:JOB_TYPE"
    jobtypes._loaded.pop(JOB_TYPE_NAME, None)
    saved = (config.RERUN_UNKNOWN, config.GRAPH, config.TRIP_JOBS,
             config.BUDGET_RERUNS_PER_HOUR, config.BUDGET_RERUNS_PER_DAY,
             config.BUDGET_DAG_RERUNS_PER_HOUR, config.BUDGET_DAG_RERUNS_PER_DAY,
             config.BUDGET_MEMORY_MB_PER_HOUR)
    # Jobs whose output nobody declared are re-run by the rule, so each failure shows the
    # rule's answer; by default they would be held for a human (docs/rerun-safety.md).
    config.RERUN_UNKNOWN, config.GRAPH = "allow", "on"
    # A scenario of a dozen failures in a minute is not an incident of this ledger: the
    # kill switch's trip and budgets (docs/safety-limits.md) are not part of what it shows.
    (config.TRIP_JOBS, config.BUDGET_RERUNS_PER_HOUR, config.BUDGET_RERUNS_PER_DAY,
     config.BUDGET_DAG_RERUNS_PER_HOUR, config.BUDGET_DAG_RERUNS_PER_DAY,
     config.BUDGET_MEMORY_MB_PER_HOUR) = (0,) * 6
    log = (lambda _m: None) if quiet else out
    try:
        with scratch_schema(dsn, keep, out) as (conn, schema):
            # One declared output, valid long before the scenario, next to the found ones.
            ledger.sync_outputs(conn, [{"scheduler": SCHEDULER, "workflow_id": "sales",
                                        "task_id": "writer_c", "job": "writer_c",
                                        "job_type": JOB_TYPE_NAME, "external_writes": "none", "outputs": [
                {"kind": "iceberg_table", "identifier": "lake.sales.orders",
                 "write_mode": "merge", "rerun_safe": "yes"}]},
                {"scheduler": SCHEDULER, "workflow_id": "ingest", "task_id": "clicks_feeder",
                 "job": "clicks_feeder", "job_type": JOB_TYPE_NAME, "external_writes": "none", "outputs": [
                {"kind": "iceberg_table", "identifier": "lake.sales.clicks",
                 "write_mode": "append", "rerun_safe": "yes"}]}])
            with conn.cursor() as cur:
                cur.execute("UPDATE job_output SET valid_from = now() - interval '30 days' "
                            "WHERE source = 'declared'")
            conn.commit()
            sc = Scenario(client, log, lclients[0] if lclients else None)
            key = play(sc)
            now = ledger.now(conn)
            result = {"answers": {name: context.ask(conn, fid, now) for name, fid in key.items()},
                      "key": key}
            jrows = _jev_rows(conn)
            if compare and client:
                without_graph(client, jrows)
            result["jev"] = jev_summary(jrows)
            if lclients:
                score_with_models(conn, lclients, now, log)
            result["decisions"] = [{
                "scenario": r["scenario"], "job": r["job"], "attempt": r["attempt"],
                "error": r["decision"].error_code, "action": r["decision"].action,
                "delay_s": r["decision"].delay_s, "reason": r["decision"].reason,
                "incident": r["decision"].incident_id, "alert": r["decision"].alert,
                "jev": [{k: v for k, v in j.items() if k != "context"}
                        for j in jrows.get(r["decision"].failure_id, [])]}
                for r in sc.decisions]
            result["compare"] = comparison(
                conn, jrows, [(c.model, c.mode) for c in lclients], sc.decisions)
            result["judges"] = judge_summary(result["compare"], [c.model for c in lclients])
            graph = export.collect(conn)
            result["mermaid"] = export.to_mermaid(graph)
            sections = [("Decisions (the rule decides; Jev scores in shadow)",
                         [["scenario", "job", "error", "decision", "jev scores"]] + [
                             [d["scenario"], d["job"], d["error"],
                              d["action"] + (f" {d['delay_s']}s" if d["delay_s"] else ""),
                              ", ".join(
                                  f"{j['candidate']}: {j['score'] if j['score'] is not None else j['status']}"
                                  + (f" (without graph {j['score_without_graph']})"
                                     if j.get("score_without_graph") is not None else "")
                                  for j in d["jev"]) or "-"]
                             for d in result["decisions"]]),
                        ("The six questions", [["question", "asked about", "answer"]] + [
                            [label, f"{who} (#{key[k]})",
                             context.describe(q, result["answers"][k], CODES[k])]
                            for label, k, q, who in QUESTIONS])]
            if lclients:
                sections.insert(1, ("Judges side by side (shadow: only the rule decides)",
                                    _compare_table(result["compare"], [c.model for c in lclients])))
            sub = ("Synthetic scenario, replayed through the real judgment code. "
                   + ("Jev scores are live, in shadow." if client else "No JEV_API_KEY: rule only."))
            result["html"] = export.to_html(graph, "Failure knowledge graph", sub, sections)
            result["schema"] = schema
    finally:
        (config.RERUN_UNKNOWN, config.GRAPH, config.TRIP_JOBS, config.BUDGET_RERUNS_PER_HOUR,
         config.BUDGET_RERUNS_PER_DAY, config.BUDGET_DAG_RERUNS_PER_HOUR,
         config.BUDGET_DAG_RERUNS_PER_DAY, config.BUDGET_MEMORY_MB_PER_HOUR) = saved
    if out_dir:
        import pathlib
        d = pathlib.Path(out_dir)
        d.mkdir(parents=True, exist_ok=True)
        (d / "graph.mmd").write_text(result["mermaid"], encoding="utf-8")
        (d / "graph.html").write_text(result["html"], encoding="utf-8")
        (d / "answers.json").write_text(json.dumps(
            {"decisions": result["decisions"], "jev": result["jev"],
             "compare": result["compare"], "judges": result["judges"],
             "answers": result["answers"]}, indent=1, default=str), encoding="utf-8")
    _print(result, client is not None, out)
    return result


def _fmt(x) -> str:
    return "-" if x is None else f"{x:.2f}"


def _compare_table(rows: list[dict], models: list[str]) -> list[list[str]]:
    """The side-by-side table: scores with the graph facts, and without in brackets."""
    head = ["scenario", "job", "rule decision", "candidate", "observed", "label (re-run ok?)",
            "jev (ms)"] + [f"{m} (ms)" for m in models]
    out = [head]
    for r in rows:
        j = r["jev"]
        cells = [r["scenario"], r["job"], r["rule"], r["candidate"], r["observed"],
                 (f"{r['label'][0]} ({r['label'][1]})" if r["label"][0] else "-"),
                 "-" if not j else (f"{_fmt(j['score'])} [{_fmt(j['without_graph'])}] "
                                    f"({j['ms']})" if j["score"] is not None else j["status"])]
        for m in models:
            x = r["llm"].get(m)
            cells.append("-" if not x else (
                f"{_fmt(x['score'])} [{_fmt(x['without_graph'])}] ({x['ms']})"
                if x["score"] is not None else x["status"]))
        out.append(cells)
    return out + [["", "", "", "", "", "", "score with graph facts [without] (latency)"]
                  + [""] * len(models)]


def _print(result: dict, live: bool, out) -> None:
    out("remediator graph demo: a synthetic scenario, judged by the real code (nothing is run).")
    out("")
    for d in result["decisions"]:
        head = f"[{d['scenario']}] {d['job']:<16} {d['error']:<21} -> {d['action']}"
        out(head + (f" {d['delay_s']}s" if d["delay_s"] else ""))
        out(f"      {d['reason']}")
        if d["jev"]:
            out("      jev (shadow): " + ", ".join(
                f"{j['candidate']} = {j['score'] if j['score'] is not None else j['status']}"
                + (f" (without graph facts: {j['score_without_graph']})"
                   if j.get("score_without_graph") is not None else "")
                for j in d["jev"]))
    out("")
    names = {"Q1": "same-table conflicts", "Q2": "upstream", "Q3": "shared infrastructure",
             "Q4": "track record", "Q5": "incident", "Q6": "look-alikes"}
    for label, k, q, who in QUESTIONS:
        out(f"{label} {names[label]} ({who})\n      "
            f"{context.describe(q, result['answers'][k], CODES[k])}")
    out("")
    j = result["jev"]
    if live:
        out(f"Jev (live, shadow): {j['calls']} judgment(s), by status {j['by_status']}"
            + (f", scores {j['score_min']}..{j['score_max']} (mean {j['score_mean']})"
               if j["score_mean"] is not None else ""))
        if j["compared"]:
            out(f"Re-scored without the graph facts: {j['compared']} state(s), mean absolute "
                f"change {j['mean_abs_change']} (one scenario, one run: not a measurement of "
                f"whether the facts help).")
    else:
        out("No JEV_API_KEY in the environment: rule decisions only, no Jev scores.")
    for name, v in (result.get("judges") or {}).items():
        if v["calls"] and name != "jev":
            out(f"{name}: {v['answered']}/{v['calls']} answered, median {v['median_ms']} ms per call; "
                f"{v['agree_with_label']}/{v['labelled']} on the side of the label, "
                f"yes-rows above no-rows {v['rank_yes_over_no']} (label: observed outcome, else "
                f"assumed; synthetic, tiny n)")
