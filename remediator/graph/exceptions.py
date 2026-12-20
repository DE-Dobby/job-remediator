"""Exception -> fix, as part of the graph.

    load(conn, rows, ...)       put catalog rows into the graph as Exception nodes, with
                                the candidate fixes the type's rules give and the evidence
                                URLs found for them
    link_failure(conn, id, t)   record that a failure was seen as catalogued exceptions
    fixes_for(conn, ...)        the known fixes of a failure or an exception, with provenance
    coverage(conn)              per project and version: exceptions with at least one fix

An Exception is a name a project documents (a Spark error condition, an exception class, an
S3 error code, a SQLSTATE class). It is linked to the remediator's error type, to its
candidate fixes (a setting and a direction, a re-run, a wait, or escalate) and to Evidence:
URLs only (official pages, fixed issues, accepted answers), never copied text.

Two rules keep this honest.

  * A fix is `source-backed` only when a linked source says it: the project's own message
    for the condition names the setting, or an accepted answer / fixed issue that mentions
    the exception has a cause that names the same kind of fix. Everything else carries the
    provenance of its catalog row (agent-judged, codex-reviewed, needs-evidence).
  * A catalog entry never says a re-run is safe. `rerun_safety` is 'conditional' (safe only
    where the job's declared writes are idempotent, which the ledger knows), 'unsafe' (the
    first run's outcome is unknown) or 'n/a'.

The graph adds context to a judgment (what is known about this exception); it never adds
an action the rules did not choose (docs/ontology.md, 6.6).
"""
from __future__ import annotations

import collections
import json
import os
import re

# project -> (component, the version its identifiers were read from)
VERSIONS = {
    "spark-error-conditions": "v4.3.0", "iceberg-java": "apache-iceberg-1.10.0",
    "pyiceberg": "pyiceberg-0.12.0", "airflow": "3.1.0", "python-builtins": "3.13",
    "kubernetes-reasons": "1.33", "hadoop-s3a-jvm": "3.4",
}
# Which projects a failure's names are looked up in, by what produced the failure
FAMILIES = {
    "spark": ("spark-error-conditions", "iceberg-java", "hadoop-s3a-jvm", "kubernetes-reasons",
              "python-builtins"),
    "airflow_task": ("airflow", "pyiceberg", "python-builtins"),
}
# What a fix's `retryable` says, from the catalog's answer
RETRYABLE = {"as_is": "yes", "with_change": "yes", "depends": "depends", "no": "no"}

# The setting an `adjust` moves -> where it is documented (the whole page: not every
# setting has an anchor)
SPARK_CONF = "https://spark.apache.org/docs/latest/configuration.html"
SPARK_SQL = "https://spark.apache.org/docs/latest/sql-performance-tuning.html"
KNOB_DOCS = {
    "executor.memory": SPARK_CONF, "executor.memoryOverhead": SPARK_CONF,
    "driver.memory": SPARK_CONF, "driver.memoryOverhead": SPARK_CONF,
    "conf.spark.executor.pyspark.memory": SPARK_CONF,
    "conf.spark.kryoserializer.buffer.max": SPARK_CONF,
    "conf.spark.shuffle.io.maxRetries": SPARK_CONF, "conf.spark.network.timeout": SPARK_CONF,
    "conf.spark.sql.shuffle.partitions": SPARK_SQL,
    "conf.spark.sql.autoBroadcastJoinThreshold": SPARK_SQL,
    "conf.spark.sql.broadcastTimeout": SPARK_SQL,
    "conf.spark.sql.execution.arrow.maxBytesPerBatch": SPARK_CONF,
}
_CONF = re.compile(r"\bspark\.[A-Za-z][A-Za-z0-9_.]*[A-Za-z0-9]")
_CONDITION = re.compile(r"\[([A-Z][A-Z0-9_.]{3,})\]")


# ---------------------------------------------------------------- loading

CATALOGS = ("catalog_map.csv", "catalog_components.csv")


def load_all(conn, projects_dir: str | None = None, corpus_dir: str | None = None) -> dict:
    """Load every catalog CSV of the package into the graph, then the corpus evidence.

    Args:
        projects_dir: where the projects' source files are (spark/error-conditions.json and
            the page spark/sql-error-conditions.html, when present).
        corpus_dir: the public corpus (corpus.items layout), when present.
    """
    import csv
    here = os.path.join(os.path.dirname(os.path.dirname(__file__)), "public_eval")
    rows: list[dict] = []
    for name in CATALOGS:
        path = os.path.join(here, name)
        if os.path.exists(path):
            with open(path, encoding="utf-8", newline="") as f:
                rows += list(csv.DictReader(f))
    anchors = None
    if projects_dir:
        page = os.path.join(projects_dir, "spark", "sql-error-conditions.html")
        if os.path.exists(page):
            with open(page, encoding="utf-8") as f:
                anchors = set(re.findall(r'id="([a-z0-9-]+)"', f.read()))
    spark_dir = projects_dir if projects_dir and os.path.exists(
        os.path.join(projects_dir, "spark", "error-conditions.json")) else None
    out = {"catalog": load(conn, rows, spark_dir=spark_dir, spark_anchors=anchors)}
    if corpus_dir:
        out["corpus"] = attach_corpus(conn, corpus_dir)
    return out

def _rules(conn) -> dict[str, list[dict]]:
    """error_code -> its rules, lowest priority first."""
    with conn.cursor() as cur:
        cur.execute("""SELECT error_code, action, target_path, direction, delay_s
                       FROM remediation_rules ORDER BY error_code, priority""")
        out: dict[str, list[dict]] = collections.defaultdict(list)
        for code, action, path, direction, delay in cur.fetchall():
            out[code].append({"action": action, "knob": path or "", "direction": direction,
                              "delay_s": delay})
    conn.commit()
    return out


def fixes_of(row: dict, rules: dict[str, list[dict]]) -> list[dict]:
    """The candidate fixes of a catalog row: what the rules of its type do, narrowed by the
    row's own answer about re-running.

    Nothing here says a re-run is safe. A row whose answer is 'no' only escalates; one whose
    answer is 'depends' keeps the rule's action with retryable 'depends'; 'with_change' keeps
    only the settings to move; 'as_is' keeps the rule as it is.
    """
    code, rerun = row.get("our_type") or "", row["rerun"]
    if row.get("provenance") == "needs-evidence":
        # nobody could settle it: the only fix is a person's, and it is not known to be safe
        return [{"action": "escalate", "knob": "", "direction": None, "delay_s": None,
                 "retryable": "no" if rerun == "no" else "depends", "rerun_safety": "n/a"}]
    chosen = rules.get(code) or []
    out, seen = [], set()
    for r in chosen:
        action = r["action"]
        if rerun == "no" and action != "escalate":
            continue
        if rerun == "with_change" and action != "adjust":
            continue
        if rerun == "as_is" and action == "adjust":
            continue
        key = (action, r["knob"])
        if key in seen:
            continue
        seen.add(key)
        safety = ("n/a" if action == "escalate" and code != "commit_state_unknown"
                  else "unsafe" if code == "commit_state_unknown" else "conditional")
        out.append({"action": action, "knob": r["knob"], "direction": r["direction"],
                    "delay_s": r["delay_s"],
                    "retryable": "no" if action == "escalate" and rerun != "depends"
                    else RETRYABLE.get(rerun, "depends"),
                    "rerun_safety": safety})
    if not out and code in ("", "unknown") and rerun in ("no", "depends"):
        # a deterministic error, or one nobody can classify: the fix is a human's
        out.append({"action": "escalate", "knob": "", "direction": None, "delay_s": None,
                    "retryable": RETRYABLE[rerun], "rerun_safety": "n/a"})
    return out


def _docs_anchor(identifier: str) -> str:
    return re.sub(r"[_.]", "-", identifier.lower())


def _kind_of(url: str) -> str:
    if "raw.githubusercontent.com" in url or "github.com" in url and "/blob/" in url:
        return "source"
    return "docs"


def load(conn, rows: list[dict], *, spark_dir: str | None = None,
         spark_anchors: set[str] | None = None) -> dict:
    """Write catalog rows into the graph (idempotent).

    Args:
        rows: catalog_map.csv rows: project, id, our_type, rerun, provenance, confidence,
            review, evidence_url (and `version` when the project is not in VERSIONS).
        spark_dir: a directory holding spark/error-conditions.json: gives each Spark
            condition its SQLSTATE and the settings its own message names (a source-backed fix).
        spark_anchors: the ids of Spark's sql-error-conditions.html page, to link a condition
            to its section.

    Returns:
        counts: exceptions, fixes, evidence, source_backed_fixes.
    """
    rules = _rules(conn)
    spark: dict[str, dict] = {}
    if spark_dir:
        from remediator.public_eval import catalog
        spark = {c["name"]: c for c in catalog.spark_conditions(spark_dir)}
    n = collections.Counter()
    with conn.cursor() as cur:
        for row in rows:
            project, ident = row["project"], row["id"]
            version = row.get("version") or VERSIONS.get(project, "unversioned")
            code = row.get("our_type") or None
            if code in ("unknown", "non_resource", "not_a_failure"):
                code = code if code != "not_a_failure" else None
            cur.execute("SELECT 1 FROM error_types WHERE error_code = %s", (code,))
            if code and not cur.fetchone():
                code = None
            sqlstate = (spark.get(ident) or {}).get("sqlstate")
            cur.execute("""
                INSERT INTO exception_ref (project, version, identifier, sqlstate, error_code,
                                           rerun, review, provenance, confidence)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (project, version, identifier) DO UPDATE SET
                  sqlstate = EXCLUDED.sqlstate, error_code = EXCLUDED.error_code,
                  rerun = EXCLUDED.rerun, review = EXCLUDED.review,
                  provenance = EXCLUDED.provenance, confidence = EXCLUDED.confidence
                RETURNING exception_id""",
                        (project, version, ident, sqlstate, code, row["rerun"],
                         row.get("review") or None, row.get("provenance") or "agent-judged",
                         row.get("confidence") or "low"))
            eid = cur.fetchone()[0]
            n["exceptions"] += 1
            fix_ids = {}
            for f in fixes_of({**row, "our_type": code}, rules):
                cur.execute("""
                    INSERT INTO exception_fix (exception_id, action, knob, direction, delay_s,
                                               retryable, rerun_safety, provenance, confidence)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (exception_id, action, knob) DO UPDATE SET
                      direction = EXCLUDED.direction, delay_s = EXCLUDED.delay_s,
                      retryable = EXCLUDED.retryable, rerun_safety = EXCLUDED.rerun_safety,
                      confidence = EXCLUDED.confidence
                    RETURNING fix_id""",
                            (eid, f["action"], f["knob"], f["direction"], f["delay_s"],
                             f["retryable"], f["rerun_safety"],
                             row.get("provenance") or "agent-judged",
                             row.get("confidence") or "low"))
                fix_ids[(f["action"], f["knob"])] = cur.fetchone()[0]
                n["fixes"] += 1
                doc = KNOB_DOCS.get(f["knob"])
                if doc:
                    n["evidence"] += _evidence(cur, eid, fix_ids[(f["action"], f["knob"])], doc,
                                               "docs", "documents_knob", False)
            # the project's own page for the exception
            url = row.get("evidence_url") or ""
            if url:
                n["evidence"] += _evidence(cur, eid, None, url, _kind_of(url),
                                           "documents_exception", False)
            if project == "spark-error-conditions" and spark_anchors is not None \
                    and _docs_anchor(ident) in spark_anchors:
                n["evidence"] += _evidence(
                    cur, eid, None,
                    f"https://spark.apache.org/docs/latest/sql-error-conditions.html#"
                    f"{_docs_anchor(ident)}", "docs", "documents_exception", False)
            # a setting the condition's own message names is a source-backed fix
            tpl = (spark.get(ident) or {}).get("template") or ""
            for conf in dict.fromkeys(_CONF.findall(tpl)):
                cur.execute("""
                    INSERT INTO exception_fix (exception_id, action, knob, direction, retryable,
                                               rerun_safety, provenance, confidence)
                    VALUES (%s,'adjust',%s,NULL,'depends','conditional','source-backed','high')
                    ON CONFLICT (exception_id, action, knob) DO UPDATE SET
                      provenance = 'source-backed', confidence = 'high'
                    RETURNING fix_id""", (eid, f"conf.{conf}"))
                fid = cur.fetchone()[0]
                n["fixes"] += 1
                n["source_backed_fixes"] += 1
                if spark_anchors is not None and _docs_anchor(ident) in spark_anchors:
                    n["evidence"] += _evidence(
                        cur, eid, fid,
                        f"https://spark.apache.org/docs/latest/sql-error-conditions.html#"
                        f"{_docs_anchor(ident)}", "docs", "documents_fix", True)
    conn.commit()
    return dict(n)


def _evidence(cur, eid: int, fid: int | None, url: str, kind: str, relation: str,
              supports: bool) -> int:
    """Insert one evidence URL; the same URL for the same exception is kept once (a fix's
    link wins over a bare one). Returns 1 when a row is new."""
    cur.execute("""
        INSERT INTO exception_evidence (exception_id, fix_id, url, kind, relation, supports_fix)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (exception_id, url) DO UPDATE SET
          fix_id = COALESCE(EXCLUDED.fix_id, exception_evidence.fix_id),
          relation = CASE WHEN EXCLUDED.supports_fix THEN EXCLUDED.relation
                          ELSE exception_evidence.relation END,
          supports_fix = exception_evidence.supports_fix OR EXCLUDED.supports_fix
        RETURNING (xmax = 0)""", (eid, fid, url, kind, relation, supports))
    return 1 if cur.fetchone()[0] else 0


# ---------------------------------------------------------------- corpus evidence

SOURCE_KIND = {"stackoverflow": ("so", "answered"), "jira": ("jira", "resolved"),
               "github": ("github", "reported")}
PER_SOURCE_URLS = {"stackoverflow": 3, "jira": 3, "github": 2}


# An item of a repository or a JIRA project can only be about the projects that live there;
# Stack Overflow questions are about any
REPO_PROJECTS = {
    "apache/iceberg": ("iceberg-java",), "apache/iceberg-python": ("pyiceberg", "python-builtins"),
    "apache/airflow": ("airflow", "python-builtins"),
    "kubeflow/spark-operator": ("spark-error-conditions", "kubernetes-reasons", "iceberg-java",
                                "hadoop-s3a-jvm", "python-builtins"),
}
JIRA_PROJECTS = ("spark-error-conditions", "iceberg-java", "hadoop-s3a-jvm", "python-builtins")


def _projects_of(source: str, url: str | None) -> tuple[str, ...] | None:
    """The catalog projects a corpus item may be about, or None for any."""
    if source == "jira":
        return JIRA_PROJECTS
    if source == "github":
        m = re.search(r"github\.com/([^/]+/[^/]+)/", url or "")
        return REPO_PROJECTS.get(m.group(1)) if m else ()
    return None


def _tokens(text: str) -> set[str]:
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_.]*[A-Za-z0-9_]", text))


def attach_corpus(conn, corpus_dir: str) -> dict:
    """Count how often each catalogued exception appears in the error text of the public
    corpus (Stack Overflow, Apache JIRA, GitHub issues), and link up to a few items as evidence.

    An item matches an exception only when the identifier is a whole token of its *error*
    text (the stack trace or error block), not of its prose. An item *supports* a fix when
    the cause it reports (its accepted answer, resolution or explanation), read by the
    corpus rules, is the exception's own error type. The item's text is not stored: its URL
    and the counts are.

    Returns:
        {source: matched items}, plus 'supports_fix' (items that support a fix).
    """
    from remediator.public_eval import corpus
    urls = {}
    for fn in sorted(os.listdir(corpus_dir)):
        if fn.endswith(".jsonl"):
            with open(os.path.join(corpus_dir, fn), encoding="utf-8") as f:
                for line in f:
                    d = json.loads(line)
                    urls[d["id"]] = d.get("url")
    items = corpus.items(corpus_dir)
    with conn.cursor() as cur:
        cur.execute("SELECT exception_id, identifier, error_code, project FROM exception_ref")
        refs = cur.fetchall()
    by_ident: dict[str, list[tuple[int, str | None, str]]] = collections.defaultdict(list)
    for eid, ident, code, proj in refs:
        by_ident[ident].append((eid, code, proj))
    counts: dict[int, collections.Counter] = collections.defaultdict(collections.Counter)
    hits: dict[tuple[int, str], list] = collections.defaultdict(list)
    out = collections.Counter()
    for it in items:
        toks = _tokens(it["error"])
        cause_type = None
        allowed = _projects_of(it["source"], urls.get(it["id"]))
        for ident in toks & by_ident.keys():
            if cause_type is None:
                cause_type = corpus.label(it["cause"])[0] or ""
            for eid, code, proj in by_ident[ident]:
                if allowed is not None and proj not in allowed:
                    continue
                counts[eid][it["source"]] += 1
                supports = bool(cause_type) and cause_type == code
                hits[(eid, it["source"])].append((it["created"], it["id"], supports))
    with conn.cursor() as cur:
        for eid, c in counts.items():
            for src, k in c.items():
                cur.execute("""INSERT INTO exception_occurrence (exception_id, source, n)
                               VALUES (%s,%s,%s)
                               ON CONFLICT (exception_id, source) DO UPDATE SET n = EXCLUDED.n""",
                            (eid, src, k))
                out[src] += k
        for (eid, src), lst in hits.items():
            lst.sort(key=lambda t: (not t[2], str(t[0])), reverse=False)
            kind, relation = SOURCE_KIND[src]
            for _, item_id, supports in lst[:PER_SOURCE_URLS[src]]:
                url = urls.get(item_id)
                if not url:
                    continue
                fid = None
                if supports:
                    cur.execute("""SELECT fix_id FROM exception_fix WHERE exception_id = %s
                                   ORDER BY (action = 'adjust') DESC, fix_id LIMIT 1""", (eid,))
                    got = cur.fetchone()
                    fid = got[0] if got else None
                _evidence(cur, eid, fid, url, kind, relation, supports and fid is not None)
                if supports and fid is not None:
                    out["supports_fix"] += 1
                    cur.execute("""UPDATE exception_fix SET provenance = 'source-backed'
                                   WHERE fix_id = %s""", (fid,))
    conn.commit()
    return dict(out)


# ---------------------------------------------------------------- linking a failure

def link_failure(conn, failure_id: int, as_of, family: str = "spark") -> int:
    """Record that a failure was seen as the catalogued exceptions its names point at.

    The names are the failure's own: its stored exception and error-condition signals, the
    class its error text names and the `[CONDITION]` in its text. A name is looked up in the
    projects of the family that produced the failure (FAMILIES), so a Java `CommitFailedException`
    of a Spark job is the Iceberg one and the same name in an Airflow task is PyIceberg's.

    Returns:
        the number of links written.
    """
    projects = FAMILIES.get(family, FAMILIES["spark"])
    with conn.cursor() as cur:
        cur.execute("SELECT value FROM signals WHERE failure_id = %s "
                    "AND kind IN ('exception', 'error_condition') AND value IS NOT NULL",
                    (failure_id,))
        names = {v for (v,) in cur.fetchall()}
        cur.execute("SELECT error_class, error_text FROM failures WHERE failure_id = %s",
                    (failure_id,))
        row = cur.fetchone()
        if row:
            if row[0]:
                names.add(row[0].split(".")[-1])
                names.add(row[0])
            names |= set(_CONDITION.findall(row[1] or ""))
        if not names:
            conn.commit()
            return 0
        cur.execute("""
            INSERT INTO failure_exception (failure_id, exception_id, observed_at)
            SELECT %s, exception_id, %s FROM exception_ref
            WHERE identifier = ANY(%s) AND project = ANY(%s)
            ON CONFLICT DO NOTHING""", (failure_id, as_of, sorted(names), list(projects)))
        n = cur.rowcount
    conn.commit()
    return n


# ---------------------------------------------------------------- asking

def _fixes(cur, eids: list[int]) -> dict[int, list[dict]]:
    cur.execute("""SELECT f.exception_id, f.fix_id, f.action, f.knob, f.direction, f.delay_s,
                          f.retryable, f.rerun_safety, f.provenance, f.confidence,
                          COALESCE(array_agg(e.url ORDER BY e.relation, e.url)
                                   FILTER (WHERE e.url IS NOT NULL), '{}')
                   FROM exception_fix f
                   LEFT JOIN exception_evidence e ON e.fix_id = f.fix_id
                   WHERE f.exception_id = ANY(%s)
                   GROUP BY f.fix_id ORDER BY f.exception_id, f.fix_id""", (eids,))
    out: dict[int, list[dict]] = collections.defaultdict(list)
    for (eid, fid, action, knob, direction, delay, retryable, safety, prov, conf, urls) in cur.fetchall():
        out[eid].append({"fix_id": fid, "action": action, "knob": knob or None,
                         "direction": direction, "delay_s": delay, "retryable": retryable,
                         "rerun_safety": safety, "provenance": prov, "confidence": conf,
                         "evidence": urls})
    return out


def fixes_for(conn, *, failure_id: int | None = None, exception: str | None = None,
              project: str | None = None) -> list[dict]:
    """The known fixes of a failure's exceptions, or of the exceptions named `exception`.

    Returns:
        one dict per exception: project, version, identifier, sqlstate, error_code, rerun,
        review, provenance, confidence, seen (corpus items per source), evidence (URLs
        about the exception), and fixes (action, knob, direction, retryable, rerun_safety,
        provenance, confidence, evidence URLs).
    """
    with conn.cursor() as cur:
        if failure_id is not None:
            cur.execute("""SELECT r.exception_id FROM failure_exception l
                           JOIN exception_ref r USING (exception_id)
                           WHERE l.failure_id = %s AND (r.status = 'catalog'
                                 OR (r.status = 'promoted' AND r.approval = 'approved'))
                           ORDER BY r.project, r.identifier""",
                        (failure_id,))
        else:
            cur.execute("""SELECT exception_id FROM exception_ref
                           WHERE identifier = %s AND (%s::text IS NULL OR project = %s)
                             AND (status = 'catalog' OR (status = 'promoted' AND approval = 'approved'))
                           ORDER BY project, version""", (exception, project, project))
        eids = [e for (e,) in cur.fetchall()]
        if not eids:
            conn.commit()
            return []
        cur.execute("""SELECT exception_id, project, version, identifier, sqlstate, error_code,
                              rerun, review, provenance, confidence
                       FROM exception_ref WHERE exception_id = ANY(%s)
                       ORDER BY project, identifier""", (eids,))
        refs = cur.fetchall()
        fixes = _fixes(cur, eids)
        cur.execute("SELECT exception_id, source, n FROM exception_occurrence "
                    "WHERE exception_id = ANY(%s)", (eids,))
        seen: dict[int, dict] = collections.defaultdict(dict)
        for eid, src, k in cur.fetchall():
            seen[eid][src] = k
        cur.execute("""SELECT exception_id, url, relation FROM exception_evidence
                       WHERE exception_id = ANY(%s) AND fix_id IS NULL
                       ORDER BY relation, url""", (eids,))
        ev: dict[int, list] = collections.defaultdict(list)
        for eid, url, rel in cur.fetchall():
            ev[eid].append({"url": url, "relation": rel})
    conn.commit()
    return [{"exception_id": eid, "project": p, "version": v, "identifier": i, "sqlstate": s,
             "error_code": c, "rerun": r, "review": rv, "provenance": pv, "confidence": cf,
             "seen": seen.get(eid, {}), "evidence": ev.get(eid, []), "fixes": fixes.get(eid, [])}
            for eid, p, v, i, s, c, r, rv, pv, cf in refs]


def describe(found: list[dict]) -> str:
    """Say what fixes_for() found, for the console."""
    if not found:
        return "no catalogued exception"
    lines = []
    for e in found:
        head = f"{e['project']} {e['version']} {e['identifier']}"
        if e["sqlstate"]:
            head += f" (SQLSTATE {e['sqlstate']})"
        head += (f" -> {e['error_code'] or 'no kind'}; re-run answer {e['rerun']}; "
                 f"{e['provenance']}/{e['confidence']}"
                 + (f", review {e['review']}" if e["review"] else ""))
        if e["seen"]:
            head += "; seen in " + ", ".join(f"{k} {v}" for k, v in sorted(e["seen"].items()))
        lines.append(head)
        for f in e["fixes"]:
            what = f["action"] + (f" {f['knob']}" if f["knob"] else "")
            if f["direction"]:
                what += f" {f['direction']}"
            if f["delay_s"]:
                what += f" after {f['delay_s']}s"
            lines.append(f"    fix: {what}; retryable {f['retryable']}; re-run safety "
                         f"{f['rerun_safety']}; {f['provenance']}/{f['confidence']}"
                         + (f"; {len(f['evidence'])} source(s)" if f["evidence"] else ""))
            for u in f["evidence"][:3]:
                lines.append(f"      {u}")
        if not e["fixes"]:
            lines.append("    fix: none known (no kind in the taxonomy yet)")
        for x in e["evidence"][:3]:
            lines.append(f"    {x['relation']}: {x['url']}")
    return "\n".join(lines)


# ---------------------------------------------------------------- coverage

def coverage(conn) -> list[dict]:
    """Per project and version: exceptions, those with at least one concrete fix (an adjust,
    a retry or a retry_after), those whose only fix is to escalate, those with none, and of
    the first group how many have a source-backed fix."""
    with conn.cursor() as cur:
        cur.execute("""
            WITH x AS (
              SELECT r.project, r.version, r.exception_id,
                     bool_or(f.action <> 'escalate')                             AS concrete,
                     bool_or(f.action <> 'escalate' AND f.provenance = 'source-backed') AS backed,
                     bool_or(f.fix_id IS NOT NULL)                               AS any_fix,
                     bool_or(f.provenance = 'source-backed')                     AS any_backed
              FROM exception_ref r LEFT JOIN exception_fix f USING (exception_id)
              WHERE r.status <> 'candidate'
              GROUP BY r.project, r.version, r.exception_id)
            SELECT project, version, count(*),
                   count(*) FILTER (WHERE COALESCE(any_fix, false)),
                   count(*) FILTER (WHERE COALESCE(concrete, false)),
                   count(*) FILTER (WHERE COALESCE(any_fix, false) AND NOT COALESCE(concrete, false)),
                   count(*) FILTER (WHERE NOT COALESCE(any_fix, false)),
                   count(*) FILTER (WHERE COALESCE(any_backed, false)),
                   count(*) FILTER (WHERE COALESCE(backed, false))
            FROM x GROUP BY project, version ORDER BY project, version""")
        rows = cur.fetchall()
    conn.commit()
    keys = ("project", "version", "exceptions", "with_a_fix", "with_a_concrete_fix",
            "escalate_only", "no_fix", "with_a_source_backed_fix", "concrete_and_source_backed")
    return [dict(zip(keys, r)) for r in rows]


def render_coverage(rows: list[dict]) -> str:
    L = [f"{'project':<24} {'version':<22} {'exceptions':>10} {'a fix':>6} {'concrete':>8} "
         f"{'escalate':>8} {'none':>5} {'source-backed':>13}"]
    for r in rows:
        L.append(f"{r['project']:<24} {r['version']:<22} {r['exceptions']:>10} "
                 f"{r['with_a_fix']:>6} {r['with_a_concrete_fix']:>8} {r['escalate_only']:>8} "
                 f"{r['no_fix']:>5} {r['with_a_source_backed_fix']:>13}")
    tot = {k: sum(r[k] for r in rows) for k in rows[0] if k not in ("project", "version")} \
        if rows else {}
    if tot:
        L.append(f"{'all':<24} {'':<22} {tot['exceptions']:>10} {tot['with_a_fix']:>6} "
                 f"{tot['with_a_concrete_fix']:>8} {tot['escalate_only']:>8} {tot['no_fix']:>5} "
                 f"{tot['with_a_source_backed_fix']:>13}")
    return "\n".join(L)
