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
    # chaos: a job of sleeping tasks and a fault injected into one executor of its own
    # application: SIGSTOP for `hold` seconds (a long GC pause, a network stall) or SIGKILL,
    # `at` seconds after stage number `stage` starts (0: the map side, 1: the reduce side)
    "chaos": dict(tasks=8, task_s=12, mode="pause", at=4, hold=40, stage=0, once=""),
    # readfiles: many small S3 objects read with a bounded connection pool (S3A over an
    # endpoint that answers slowly)
    "readfiles": dict(path="s3a://cvdata/small", parts=64),
    # spill: a big shuffle onto a small local disk
    "writefiles": dict(path="s3a://cvdata/out", rows=200_000, payload=512, scan=2),
    "spill": dict(rows=4_000_000, payload=256, keys=1_000_000, scan=16),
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


def _executor_pids(port: str) -> list[int]:
    """Pids of the executors of the application whose driver listens on `port`."""
    import subprocess
    out = subprocess.run(["pgrep", "-f", rf"CoarseGrainedExecutorBackend.*CoarseGrainedScheduler@[^ ]*:{port}( |$)"],
                         capture_output=True, text=True).stdout.split()
    return [int(x) for x in out]


def _inject(sc, mode, at, hold, stage, once):
    """Wait for stage number `stage` (counting the stages seen), then act on one executor."""
    import os, signal, time, pathlib
    port = sc.getConf().get("spark.driver.port")
    seen: list[int] = []
    tracker = sc.statusTracker()
    while len(seen) <= stage:
        for sid in tracker.getActiveStageIds():
            if sid not in seen:
                seen.append(sid)
        time.sleep(0.2)
    time.sleep(at)
    if once and pathlib.Path(once).exists():
        return
    pids = _executor_pids(port)
    if not pids:
        print("CHAOS no executor found", flush=True)
        return
    if once:
        pathlib.Path(once).write_text(str(pids[0]))
    print(f"CHAOS {mode} pid {pids[0]} for {hold}s", flush=True)
    if mode == "kill":
        os.kill(pids[0], signal.SIGKILL)
    else:
        os.kill(pids[0], signal.SIGSTOP)
        time.sleep(hold)
        os.kill(pids[0], signal.SIGCONT)
        print("CHAOS resumed", flush=True)


def chaos(spark, tasks, task_s, mode, at, hold, stage, once):
    """Two stages of sleeping tasks (a shuffle between them); a fault is injected into one
    executor while stage `stage` runs. With the fault the job fails the way a lost executor
    or a failed shuffle fetch does (the case sets spark.task.maxFailures=1)."""
    import threading
    from pyspark.sql import functions as F
    if mode != "none":
        threading.Thread(target=_inject, args=(spark.sparkContext, mode, at, hold, stage, once),
                         daemon=True).start()
    per = max(1, int(task_s * 1000 / 100))                       # rows per task, 100 ms each
    nap = F.expr("reflect('java.lang.Thread', 'sleep', 100L)")
    df = (spark.range(0, tasks * per, 1, tasks)
          .select((F.col("id") % 64 + F.coalesce(F.length(nap), F.lit(0))).alias("k"),
                  _payload(F, 1024).alias("p")))
    out = (df.groupBy("k").agg(F.count("*").alias("c"), F.collect_list("p").alias("ps"))
           .select("k", "c", (F.size("ps") + F.coalesce(F.length(F.expr(
               "reflect('java.lang.Thread', 'sleep', 1000L)")), F.lit(0))).alias("m")))
    out.write.format("noop").mode("overwrite").save()


def readfiles(spark, path, parts):
    """Read `parts` small objects in parallel through S3A; every read holds a pooled
    connection. The case's endpoint adds latency, the pool is `fs.s3a.connection.maximum`."""
    df = spark.read.parquet(path)
    print("JOB rows", df.count(), flush=True)


def writefiles(spark, path, rows, payload, scan):
    """Write about rows x payload bytes through S3A: a file bigger than the multipart size
    goes up as parallel part uploads, each of which takes a pooled connection."""
    from pyspark.sql import functions as F
    df = spark.range(0, rows, 1, scan).select("id", _payload(F, payload).alias("p"))
    df.write.mode("overwrite").parquet(path)
    print("JOB written", flush=True)


def spill(spark, rows, payload, keys, scan):
    from pyspark.sql import functions as F
    df = spark.range(0, rows, 1, scan).select((F.col("id") % keys).alias("k"),
                                              _payload(F, payload).alias("p"))
    # the hash of p needs p after the exchange, so the whole row crosses the shuffle
    (df.repartition("k").select(F.sha2(F.col("p"), 256).alias("h"))
     .write.format("noop").mode("overwrite").save())


KINDS = {"group_list": group_list, "udf_hold": udf_hold, "bcast": bcast, "collect": collect,
         "chaos": chaos, "readfiles": readfiles, "writefiles": writefiles, "spill": spill}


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
