"""A standard Spark append. The target must already have one long column named id."""
import sys

from pyspark.sql import SparkSession

target, size, lower = sys.argv[1:]
spark = SparkSession.builder.appName("bounded-export").getOrCreate()
try:
    print(spark.sparkContext.applicationId, flush=True)
    source = spark.range(int(size))
    result = source.filter(source.id >= int(lower))
    result.writeTo(target).append()
finally:
    spark.stop()
