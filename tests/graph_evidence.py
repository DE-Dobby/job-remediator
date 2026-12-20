"""Timestamps and synthetic Spark evidence for the graph tests."""
import datetime


def _at(minutes_ago: float) -> str:
    t = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=minutes_ago)
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def shaped(writes=(), reads=(), catalog="lake", node=None, endpoint="http://minio:9000"):
    """An evidence mutator: what the plan shows, and the catalog, store and node used."""
    def mutate(ev):
        ev["history"]["sql_writes"] = [list(w) for w in writes]
        ev["history"]["sql_reads"] = [list(r) for r in reads]
        conf = ev["config"].setdefault("conf", {})
        conf[f"spark.sql.catalog.{catalog}"] = "org.apache.iceberg.spark.SparkCatalog"
        conf[f"spark.sql.catalog.{catalog}.uri"] = "https://user:secret@polaris:8181/api/catalog"
        conf["spark.hadoop.fs.s3a.endpoint"] = endpoint
        if node:
            ev["driver"]["node"] = node
    return mutate


def table(name):
    return ("iceberg_table", f"lake.sales.{name}")
