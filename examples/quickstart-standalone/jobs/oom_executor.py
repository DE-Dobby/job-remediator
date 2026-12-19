"""A job whose executors run out of memory with the default 512m heap and fit in a larger one.

Four keys, each a list of millions of strings built in one reduce task: the heap of one
executor is what decides. Written for the quickstart; nothing here is real data."""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

rows = int(sys.argv[1]) if len(sys.argv) > 1 else 5_000_000
spark = SparkSession.builder.appName("oom_executor").getOrCreate()
df = spark.range(rows).selectExpr("id % 4 AS k", "concat('order-', cast(id AS string)) AS v")
out = df.groupBy("k").agg(F.size(F.collect_list("v")).alias("n")).collect()
print("groups:", sorted((r["k"], r["n"]) for r in out))
spark.stop()
