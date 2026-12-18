"""Write the graph's edges from evidence, at the time a failure is judged.

    record_failure(conn, ...)       reads / writes from the Spark plan, the catalog and
                                    object store the run was configured with, the nodes
                                    its pods ran on
    record_dependencies(conn, ...)  depends_on from the scheduler's task dependencies and
                                    Assets, and reads / writes from an Asset's use
    ingest_openlineage(conn, ...)   reads / writes from OpenLineage run events
    record_snapshot_writers(...)    writes from the summaries of an Iceberg table's snapshots

Every edge is stamped with `observed_at`, the time it was recorded, and every query reads
only edges observed at or before the judgment's own time (queries.py). So an edge learned
after a judgment cannot change it, and re-judging an old failure gives the same answer.
`valid_from` is when the fact was true (the time of the attempt it was seen in, or the
event), not when it was learned.

Nothing here changes a decision, a rule or re-run safety: an edge found from evidence has
source 'plan', 'asset', 'openlineage' or 'iceberg', and only source 'declared' says
anything about re-run safety (ledger.rerun_safety).

A graph that cannot be written must not stop a judgment: the callers catch and log.
"""
from __future__ import annotations

import datetime
import json
from typing import Iterable

from remediator import ledger
from remediator.graph import plan

KINDS = ("iceberg_table", "path", "jdbc_table")
INFRA_ROLE = {"catalog": "catalog", "object_store": "object_store", "k8s_node": "node"}
_FS_SCHEMES = ("s3", "s3a", "s3n", "gs", "gcs", "abfs", "abfss", "wasbs", "hdfs", "file")


def _dataset(cur, kind: str, identifier: str) -> int:
    cur.execute("""INSERT INTO dataset (kind, identifier) VALUES (%s,%s)
                   ON CONFLICT (kind, identifier) DO UPDATE SET kind = EXCLUDED.kind
                   RETURNING dataset_id""", (kind, identifier))
    return cur.fetchone()[0]


def _infra(cur, kind: str, name: str) -> int:
    cur.execute("""INSERT INTO infra (kind, name) VALUES (%s,%s)
                   ON CONFLICT (kind, name) DO UPDATE SET kind = EXCLUDED.kind
                   RETURNING infra_id""", (kind, name))
    return cur.fetchone()[0]


def _writes(cur, job_id: int, dataset_id: int, source: str, valid_from, observed_at) -> bool:
    """Add a writes edge unless the job has an open one for this dataset from this source."""
    cur.execute("""
        INSERT INTO job_output (job_id, dataset_id, valid_from, source, observed_at)
        SELECT %s, %s, %s, %s, %s
        WHERE NOT EXISTS (SELECT 1 FROM job_output WHERE job_id = %s AND dataset_id = %s
                          AND source = %s AND valid_to IS NULL)
        RETURNING 1""", (job_id, dataset_id, valid_from, source, observed_at,
                         job_id, dataset_id, source))
    return cur.fetchone() is not None


def _reads(cur, job_id: int, dataset_id: int, source: str, valid_from, observed_at) -> bool:
    cur.execute("""
        INSERT INTO job_input (job_id, dataset_id, valid_from, source, observed_at)
        SELECT %s, %s, %s, %s, %s
        WHERE NOT EXISTS (SELECT 1 FROM job_input WHERE job_id = %s AND dataset_id = %s
                          AND source = %s AND valid_to IS NULL)
        RETURNING 1""", (job_id, dataset_id, valid_from, source, observed_at,
                         job_id, dataset_id, source))
    return cur.fetchone() is not None


def _depends(cur, job_id: int, upstream_id: int, source: str, valid_from, observed_at) -> bool:
    if job_id == upstream_id:
        return False
    cur.execute("""
        INSERT INTO job_dependency (job_id, upstream_job_id, source, valid_from, observed_at)
        VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING 1""",
                (job_id, upstream_id, source, valid_from, observed_at))
    return cur.fetchone() is not None


def _pair(item) -> tuple[str, str] | None:
    kind, ident = (item[0], item[1]) if isinstance(item, (list, tuple)) and len(item) == 2 \
        else (None, None)
    return (kind, ident) if kind in KINDS and isinstance(ident, str) and ident else None


def record_failure(conn, *, failure_id: int, job_id: int, ev: dict, as_of) -> dict:
    """Record what one failed attempt shows: the tables it read and wrote, the catalog,
    the object store and the nodes it used.

    Args:
        failure_id: the stored failure (its attempt and time are read from it).
        job_id: the job's internal id.
        ev: the job type's evidence. Read: history.sql_reads / sql_writes (lists of
            [kind, identifier]), config.conf, and the node of driver and executors.
        as_of: the judgment's time; stamps every edge as its observed_at.

    Returns:
        Counts of what was newly recorded: writes, reads, infra_edges, dataset_edges.
    """
    out = {"writes": 0, "reads": 0, "infra_edges": 0, "dataset_edges": 0}
    hist = ev.get("history") or {}
    writes = [p for p in map(_pair, hist.get("sql_writes") or []) if p]
    reads = [p for p in map(_pair, hist.get("sql_reads") or []) if p]
    conf = (ev.get("config") or {}).get("conf") or {}
    pods = [p for p in [ev.get("driver"), *(ev.get("executors") or [])] if p]
    found = plan.infra_of(conf, writes + reads, pods)
    with conn.cursor() as cur:
        cur.execute("""SELECT attempt_id, LEAST(COALESCE(failed_at, collected_at), %s)
                       FROM failures WHERE failure_id = %s""", (as_of, failure_id))
        row = cur.fetchone()
        if not row:
            conn.commit()
            return out
        attempt_id, at = row
        datasets: dict[tuple[str, str], int] = {}
        for pair in writes:
            datasets[pair] = _dataset(cur, *pair)
            out["writes"] += _writes(cur, job_id, datasets[pair], "plan", at, as_of)
        for pair in reads:
            datasets[pair] = _dataset(cur, *pair)
            out["reads"] += _reads(cur, job_id, datasets[pair], "plan", at, as_of)
        # Datasets the job is known to use from any source: they live in the same places.
        cur.execute("""SELECT d.kind, d.identifier, d.dataset_id FROM dataset d
                       WHERE d.dataset_id IN (SELECT dataset_id FROM job_output WHERE job_id = %s
                                              AND valid_to IS NULL
                                              UNION SELECT dataset_id FROM job_input
                                              WHERE job_id = %s AND valid_to IS NULL)""",
                    (job_id, job_id))
        for kind, ident, did in cur.fetchall():
            datasets.setdefault((kind, ident), did)
        used = {found["dataset_catalog"].get(i) for _, i in datasets} & set(found["catalogs"])
        if not used:            # nothing named a table: the default catalog, or the only one
            default = conf.get("spark.sql.defaultCatalog")
            used = {default} & set(found["catalogs"]) or (
                set(found["catalogs"]) if len(found["catalogs"]) == 1 else set())
        catalog_ids = {c: _infra(cur, "catalog", found["catalogs"][c]) for c in sorted(used)}
        store_ids = [_infra(cur, "object_store", name) for name in found["object_stores"]]
        node_ids = [_infra(cur, "k8s_node", name) for name in found["nodes"]]
        if attempt_id:
            for role, ids in (("catalog", list(catalog_ids.values())),
                              ("object_store", store_ids), ("node", node_ids)):
                for infra_id in ids:
                    cur.execute("""INSERT INTO attempt_infra (attempt_id, infra_id, role, source,
                                                              observed_at)
                                   VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING 1""",
                                (attempt_id, infra_id, role,
                                 "pod" if role == "node" else "conf", as_of))
                    out["infra_edges"] += cur.fetchone() is not None
        for (kind, ident), did in datasets.items():
            cname = found["dataset_catalog"].get(ident) if kind == "iceberg_table" else None
            targets = ([("registered_in", catalog_ids[cname])] if cname in catalog_ids else []) + [
                ("stored_in", s) for s in store_ids if kind in ("iceberg_table", "path")]
            for rel, infra_id in targets:
                cur.execute("""INSERT INTO dataset_infra (dataset_id, infra_id, relation, source,
                                                          observed_at)
                               VALUES (%s,%s,%s,'conf',%s) ON CONFLICT DO NOTHING RETURNING 1""",
                            (did, infra_id, rel, as_of))
                out["dataset_edges"] += cur.fetchone() is not None
    conn.commit()
    return out


def failure_time(conn, failure_id: int, as_of):
    """Return when a failure happened (never later than `as_of`): the time its edges were true."""
    with conn.cursor() as cur:
        cur.execute("""SELECT LEAST(COALESCE(failed_at, collected_at), %s)
                       FROM failures WHERE failure_id = %s""", (as_of, failure_id))
        row = cur.fetchone()
    conn.commit()
    return row[0] if row else as_of


def record_dependencies(conn, *, run, ids, as_of, at=None) -> dict:
    """Record the scheduler's own statements about a job: which tasks it waits for and
    which Assets it consumes and produces.

    A task's upstream tasks become `depends_on` (source 'dag') edges to the jobs of the
    same DAG. An Asset a task produces is a dataset it writes (source 'asset'), one it
    consumes is a dataset it reads; every other job known to produce an Asset this job
    consumes becomes an `depends_on` (source 'asset') edge, and the reverse.

    Args:
        run: the RunIdentity; read: upstream, inlets, outlets, scheduler, workflow_id.
        ids: ledger.Ids of the run's job and run.
        as_of: the judgment's time (observed_at).
        at: when the statements were true (the failed attempt's time); default as_of.

    Returns:
        Counts: dag_edges, asset_edges, datasets.
    """
    out = {"dag_edges": 0, "asset_edges": 0, "datasets": 0}
    upstream, inlets, outlets = (tuple(getattr(run, a, ()) or ()) for a in
                                 ("upstream", "inlets", "outlets"))
    if not (upstream or inlets or outlets):
        return out
    at = at or as_of
    with conn.cursor() as cur:
        for task in upstream:
            up = ledger._job_id(cur, run.scheduler, run.workflow_id, task, task,
                                run.job_type, run.job_kind)
            out["dag_edges"] += _depends(cur, ids.job_id, up, "dag", at, as_of)
        for uri in outlets:
            did = _dataset(cur, "path", uri)
            out["datasets"] += _writes(cur, ids.job_id, did, "asset", at, as_of)
            cur.execute("""SELECT DISTINCT job_id FROM job_input WHERE dataset_id = %s
                           AND job_id <> %s AND observed_at <= %s""", (did, ids.job_id, as_of))
            for (reader,) in cur.fetchall():
                out["asset_edges"] += _depends(cur, reader, ids.job_id, "asset", at, as_of)
        for uri in inlets:
            did = _dataset(cur, "path", uri)
            out["datasets"] += _reads(cur, ids.job_id, did, "asset", at, as_of)
            cur.execute("""SELECT DISTINCT job_id FROM job_output WHERE dataset_id = %s
                           AND job_id <> %s AND (observed_at IS NULL OR observed_at <= %s)""",
                        (did, ids.job_id, as_of))
            for (writer,) in cur.fetchall():
                out["asset_edges"] += _depends(cur, ids.job_id, writer, "asset", at, as_of)
    conn.commit()
    return out


# ---------------------------------------------------------------- OpenLineage

def _ol_dataset(d: dict) -> tuple[str, str] | None:
    """Turn an OpenLineage dataset ({namespace, name}) into (kind, identifier).

    A namespace that is a file system or object store gives a path (namespace + name);
    one that names a database gives a jdbc table; anything else is taken as a catalog
    table whose name is the identifier (Iceberg's `catalog.namespace.table`).
    """
    ns, name = str(d.get("namespace") or ""), str(d.get("name") or "")
    if not name:
        return None
    scheme = ns.split(":", 1)[0].lower()
    if scheme in _FS_SCHEMES:
        return "path", f"{ns.rstrip('/')}/{name.lstrip('/')}".rstrip("/")
    if scheme in ("postgres", "postgresql", "mysql", "mssql", "oracle", "jdbc"):
        return "jdbc_table", name
    return "iceberg_table", name


def _when(text) -> datetime.datetime | None:
    try:
        t = datetime.datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def ingest_openlineage(conn, events: Iterable[dict], as_of=None, scheduler: str | None = None
                       ) -> dict:
    """Load OpenLineage run events: every input of a job becomes a `reads` edge, every
    output a `writes` edge (source 'openlineage').

    A job is matched by its OpenLineage name: Airflow's integration names a task
    `<dag_id>.<task_id>`, which is matched against the ledger's (workflow_id, task_id);
    anything else is matched to a job's label. An event whose job the ledger does not
    know is counted, not created: lineage for jobs the remediator never sees is not its
    business.

    Args:
        events: parsed RunEvents (dicts). Facets other than inputs and outputs are ignored.
        as_of: the time the edges are recorded; defaults to the database clock.
        scheduler: restrict matching to one scheduler instance.

    Returns:
        {"events", "matched", "unmatched", "writes", "reads"}.
    """
    as_of = as_of or ledger.now(conn)
    out = {"events": 0, "matched": 0, "unmatched": 0, "writes": 0, "reads": 0}
    with conn.cursor() as cur:
        for ev in events:
            out["events"] += 1
            job = ev.get("job") or {}
            name = str(job.get("name") or "")
            cur.execute("""SELECT job_id FROM job
                           WHERE (workflow_id <> '' AND workflow_id || '.' || task_id = %s
                                  OR job_name = %s)
                             AND (%s::text IS NULL OR scheduler = %s)
                           ORDER BY job_id LIMIT 1""", (name, name, scheduler, scheduler))
            row = cur.fetchone()
            if not row:
                out["unmatched"] += 1
                continue
            out["matched"] += 1
            at = min(_when(ev.get("eventTime")) or as_of, as_of)
            for d in ev.get("outputs") or []:
                pair = _ol_dataset(d)
                if pair:
                    out["writes"] += _writes(cur, row[0], _dataset(cur, *pair), "openlineage",
                                             at, as_of)
            for d in ev.get("inputs") or []:
                pair = _ol_dataset(d)
                if pair:
                    out["reads"] += _reads(cur, row[0], _dataset(cur, *pair), "openlineage",
                                           at, as_of)
    conn.commit()
    return out


def load_openlineage(text: str) -> list[dict]:
    """Parse a file of OpenLineage events: one JSON object, a JSON array, or JSON lines."""
    text = text.strip()
    if not text:
        return []
    try:
        data = json.loads(text)
        return data if isinstance(data, list) else [data]
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]


# ---------------------------------------------------------------- Iceberg metadata

def record_snapshot_writers(conn, table: str, snapshots: list[dict], as_of=None) -> dict:
    """Say who wrote a table from the summaries of its snapshots.

    Spark's Iceberg writer puts the application id in every snapshot's summary
    (`spark.app.id`, `app-id`; see iceberg_check.py). A snapshot whose application id is
    one of a stored failure's makes that failure's job a writer of the table (source
    'iceberg'), valid from the snapshot's time. Only jobs that failed at least once can be
    matched: the ledger keeps the application id of failed attempts only.

    Args:
        table: the table's identifier (`catalog.namespace.table`).
        snapshots: [{timestamp_ms, summary: {str: str}}], as iceberg_check reads them.
        as_of: the time recorded as observed; defaults to the database clock.

    Returns:
        {"snapshots", "matched", "writes"}.
    """
    as_of = as_of or ledger.now(conn)
    out = {"snapshots": len(snapshots), "matched": 0, "writes": 0}
    with conn.cursor() as cur:
        did = _dataset(cur, "iceberg_table", table)
        for s in snapshots:
            summary = s.get("summary") or {}
            app = summary.get("spark.app.id") or summary.get("app-id")
            if not app:
                continue
            cur.execute("""SELECT DISTINCT job_id FROM failures
                           WHERE raw->>'spark_app_id' = %s AND job_id IS NOT NULL""", (app,))
            at = datetime.datetime.fromtimestamp((s.get("timestamp_ms") or 0) / 1000,
                                                 datetime.timezone.utc)
            for (job_id,) in cur.fetchall():
                out["matched"] += 1
                out["writes"] += _writes(cur, job_id, did, "iceberg", min(at, as_of), as_of)
    conn.commit()
    return out
