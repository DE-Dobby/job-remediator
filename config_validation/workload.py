"""Parameterised fault workloads for the config-change validation.

One program, several kinds, so the same job runs on a laptop (`local-cluster` or
Standalone) and on the k3d cluster. Every kind generates its own data from
`spark.range`, except the broadcast kinds, which read a parquet table that
`--prepare` writes once.

    group_list   groupBy(key).collect_list(payload)       heap, skew_partition, skew
    udf_hold     pandas/python UDF that holds memory       python_mem, jvm_overhead
    bcast        join against a table the threshold broadcasts   driver / broadcast
    collect      collect() of rows to the driver           driver (maxResultSize, heap)

Usage: workload.py KIND [--name value ...]; see `PARAMS`. A run prints `JOB kind=...`
and `JOB action=done` when it finished.
"""
from __future__ import annotations

import argparse
import sys

PARAMS = {
    "group_list": dict(rows=400_000, keys=200, hot=0.0, payload=64, scan=16),
    "udf_hold": dict(rows=200_000, hold_mb=200, payload=64, scan=4, mode="pandas"),
    "bcast": dict(rows=500_000, payload=512, path="/tmp/cv_bcast", probe=1_000_000_000, hint=0),
    "collect": dict(rows=1_000_000, payload=64, scan=8),
}


def _payload(F, n: int):
    """A string column of about n characters, different digests so lz4 cannot shrink it."""
    reps = max(1, n // 64)
    cols = [F.sha2(F.concat(F.col("id").cast("string"), F.lit(f"/{i}")), 256)
            for i in range(reps)]
    return F.concat(*cols) if reps > 1 else F.substring(cols[0], 1, n)


def group_list(spark, rows, keys, hot, payload, scan):
    from pyspark.sql import functions as F
    df = spark.range(0, rows, 1, scan)
    if hot > 0:     # a fraction `hot` of the rows share key 0, the rest spread over `keys`
        k = F.when(F.rand(7) < hot, F.lit(0)).otherwise((F.col("id") % keys) + 1)
    else:
        k = F.col("id") % keys
    out = (df.select(k.alias("k"), _payload(F, payload).alias("p"))
           .groupBy("k").agg(F.count("*").alias("n"), F.collect_list("p").alias("ps"))
           .select("k", "n", F.size("ps").alias("m")))
    out.write.format("noop").mode("overwrite").save()


def udf_hold(spark, rows, hold_mb, payload, scan, mode):
    """Each Python task keeps `hold_mb` of data alive while it processes its rows."""
    from pyspark.sql import functions as F
    import pandas as pd

    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")

    def hold(it):
        keep = bytearray(int(hold_mb) * 1024 * 1024)
        for i in range(0, len(keep), 4096):
            keep[i] = 1                                       # touch the pages
        for s in it:
            yield pd.Series([len(keep) % 7] * len(s))
    f = F.pandas_udf(hold, "long")
    df = spark.range(0, rows, 1, scan).select(_payload(F, payload).alias("p"))
    df.select(f("p")).write.format("noop").mode("overwrite").save()


def bcast_prepare(spark, rows, payload, path, probe, hint=0):
    from pyspark.sql import functions as F
    big = spark.range(0, rows, 1, 8).select(F.col("id").alias("k"),
                                            _payload(F, payload).alias("blob"))
    big.write.mode("overwrite").parquet(path + "/dim")


def bcast(spark, rows, payload, path, probe, hint=0):
    """The dimension side is read from parquet; the fact side is a big `range`, so Spark's
    size estimate makes the dimension the smaller side. Whether it is broadcast is the
    autoBroadcastJoinThreshold's decision (the case sets it above the dimension's size)."""
    from pyspark.sql import functions as F
    dim = spark.read.parquet(path + "/dim")
    fact = (spark.range(0, probe, 1, 8).filter(F.col("id") < 5000)
            .select(((F.col("id") * 7919) % rows).alias("k")))
    out = fact.join(F.broadcast(dim) if hint else dim, "k").agg(F.max(F.length("blob")).alias("l"))
    out.write.format("noop").mode("overwrite").save()


def collect(spark, rows, payload, scan):
    from pyspark.sql import functions as F
    df = spark.range(0, rows, 1, scan).select(F.col("id"), _payload(F, payload).alias("p"))
    n = len(df.collect())
    print(f"JOB collected={n}", flush=True)


KINDS = {"group_list": group_list, "udf_hold": udf_hold, "bcast": bcast, "collect": collect}


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("kind", choices=sorted(KINDS))
    ap.add_argument("--prepare", action="store_true")
    for kind, params in PARAMS.items():
        for k, v in params.items():
            if "--" + k not in ap._option_string_actions:
                ap.add_argument("--" + k, type=type(v), default=v)
    a = ap.parse_args(argv)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName(f"cv_{a.kind}").getOrCreate()
    kw = {k: getattr(a, k) for k in PARAMS[a.kind]}
    print(f"JOB kind={a.kind} {kw} spark={spark.version}", flush=True)
    if a.prepare:
        bcast_prepare(spark, **kw)
    else:
        KINDS[a.kind](spark, **kw)
    print("JOB action=done", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
