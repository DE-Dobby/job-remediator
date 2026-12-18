"""Read tables and infrastructure out of what the collector already holds.

Pure functions, no database and no network: text and dicts in, identifiers out.

    plan_tables(text)          the tables and paths a Spark physical plan reads and writes
    infra_of(conf, datasets)   the catalog, the object store and the node a run reached

What comes out is a name in the graph (a table, a host), never something a model is
sent: graph/context.py turns it into counts and categories first (docs/ontology.md, 6.1).
Nothing here keeps credentials: userinfo and query strings are cut from every address.
"""
from __future__ import annotations

import re
import urllib.parse

# `BatchScan lake.db.events[id#1, ...]`: how Spark prints an Iceberg (or any DSv2) scan.
_SCAN = re.compile(r"\b(?:BatchScan|Scan)\s+([A-Za-z_][\w$-]*(?:\.[A-Za-z_][\w$-]*){1,3})(?=[\s\[(,]|$)")
# `IcebergWrite(table=lake.db.out, format=PARQUET)`, and the DSv2 write nodes around it.
_WRITE = re.compile(r"IcebergWrite\(table=([A-Za-z_][\w$-]*(?:\.[A-Za-z_][\w$-]*){1,3})")
_V2_WRITE = re.compile(
    r"\b(?:AppendData|OverwriteByExpression|OverwritePartitionsDynamic|ReplaceData|"
    r"WriteDelta|MergeRows)\b[^\n]*?\b(?:table|relation)=\[?([A-Za-z_][\w$.-]*)")
# `InMemoryFileIndex(1 paths)[s3a://bucket/in]` / `Location: ... [s3a://...]`
_LOCATION = re.compile(r"(?:Location:\s*\w+\(\d+ paths?\)|InMemoryFileIndex\(\d+ paths?\))"
                       r"\[([^\]]+)\]")
# `InsertIntoHadoopFsRelationCommand s3a://bucket/out, false, Parquet, ...`
_FS_WRITE = re.compile(r"InsertIntoHadoopFsRelationCommand\s+([a-z0-9+]+://[^\s,]+)")
# Spark SQL V1 table scans: `FileScan parquet db.t[...]`, `Scan parquet spark_catalog.db.t`
_V1_SCAN = re.compile(r"\b(?:FileScan|Scan)\s+(?:parquet|orc|csv|json|hive)\s+"
                      r"([A-Za-z_][\w$-]*(?:\.[A-Za-z_][\w$-]*){1,2})(?=[\s\[(,]|$)")
_IDENT = re.compile(r"^[A-Za-z_][\w$-]*(?:\.[A-Za-z_][\w$-]*){1,3}$")


def _clean_path(p: str) -> str | None:
    u = urllib.parse.urlsplit(p.strip())
    if not u.scheme or not u.netloc:
        return None
    return f"{u.scheme}://{u.hostname or u.netloc}{u.path}".rstrip("/")


def plan_tables(text: str | None) -> dict[str, list[tuple[str, str]]]:
    """Return what one physical plan reads and writes, as (kind, identifier) pairs.

    kind is 'iceberg_table' for a catalog table (DSv2 nodes), 'path' for a location
    Spark reads or writes by path. A table that is both read and written (an upsert
    reading what it merges into) is listed under both.

    Not verified against a real History Server's plan text of every Spark and Iceberg
    version: the patterns follow the way the plan is printed in the versions the
    reproduction jobs run. A plan that does not match gives an empty list, which means
    "not known", never "reads nothing".
    """
    reads: dict[tuple[str, str], None] = {}
    writes: dict[tuple[str, str], None] = {}
    body = text or ""
    for m in _WRITE.finditer(body):
        writes[("iceberg_table", m.group(1))] = None
    for m in _V2_WRITE.finditer(body):
        ident = m.group(1).rstrip(",;)]")
        if _IDENT.match(ident) and ("iceberg_table", ident) not in writes:
            writes[("iceberg_table", ident)] = None
    for m in _SCAN.finditer(body):
        reads[("iceberg_table", m.group(1))] = None
    for m in _V1_SCAN.finditer(body):
        reads[("iceberg_table", m.group(1))] = None
    for m in _LOCATION.finditer(body):
        for part in m.group(1).split(","):
            path = _clean_path(part)
            if path:
                reads[("path", path)] = None
    for m in _FS_WRITE.finditer(body):
        path = _clean_path(m.group(1))
        if path:
            writes[("path", path)] = None
    return {"reads": list(reads), "writes": list(writes)}


def host_of(address: str | None) -> str | None:
    """Return 'host' or 'host:port' of an address, without scheme, userinfo, path or query.

    Accepts a URL, a JDBC URL ('jdbc:postgresql://u:p@h:5432/db?x=y') or a bare host:port.
    """
    if not address:
        return None
    text = address.strip()
    if text.startswith("jdbc:") and "//" in text:
        text = "//" + text.split("//", 1)[1]
    elif "://" not in text:
        text = "//" + text
    try:
        u = urllib.parse.urlsplit(text)
        host, port = u.hostname, u.port
    except ValueError:
        return None
    if not host:
        return None
    return f"{host}:{port}" if port else host


def _catalogs(conf: dict) -> dict[str, dict]:
    """Return {catalog name: {uri, warehouse}} from spark.sql.catalog.<name>[.uri|.warehouse]."""
    out: dict[str, dict] = {}
    prefix = "spark.sql.catalog."
    for key, value in conf.items():
        if not key.startswith(prefix):
            continue
        name, _, prop = key[len(prefix):].partition(".")
        if not name:
            continue
        slot = out.setdefault(name, {})
        if prop in ("uri", "warehouse", "type", "catalog-impl", "io-impl"):
            slot[prop] = value
    return out


def infra_of(conf: dict | None, datasets: list[tuple[str, str]] | None = None,
             pods: list[dict] | None = None) -> dict:
    """Return the shared resources a run reached, from its Spark conf and pods.

    Args:
        conf: the run's Spark conf (config.conf of the evidence).
        datasets: (kind, identifier) pairs the run touched; an Iceberg table's first part
            names its catalog.
        pods: pod dicts with an optional 'node' (spec.nodeName).

    Returns:
        {"catalogs": {catalog name: infra name}, "object_stores": [name], "nodes": [name],
         "dataset_catalog": {identifier: catalog name}}. An infra name is the catalog's
        own name plus the host it is at ('lake@polaris.svc:8181'), or just the host.
    """
    conf = conf or {}
    out = {"catalogs": {}, "object_stores": [], "nodes": [], "dataset_catalog": {}}
    cats = _catalogs(conf)
    for cname, props in cats.items():
        host = host_of(props.get("uri"))
        out["catalogs"][cname] = f"{cname}@{host}" if host else cname
    endpoint = host_of(conf.get("spark.hadoop.fs.s3a.endpoint"))
    if endpoint:
        out["object_stores"].append(endpoint)
    else:
        for props in cats.values():
            w = urllib.parse.urlsplit(props.get("warehouse") or "")
            if w.scheme in ("s3", "s3a", "gs", "abfs", "abfss", "wasbs") and w.netloc:
                name = f"{w.scheme}://{w.hostname or w.netloc}"
                if name not in out["object_stores"]:
                    out["object_stores"].append(name)
    for kind, ident in datasets or []:
        if kind == "iceberg_table":
            head = ident.split(".", 1)[0]
            if head in out["catalogs"]:
                out["dataset_catalog"][ident] = head
    for pod in pods or []:
        node = (pod or {}).get("node")
        if node and node not in out["nodes"]:
            out["nodes"].append(node)
    return out
