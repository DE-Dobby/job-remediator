"""Write a small Iceberg table through the REST catalog `lake` onto S3-compatible storage.
The same date written twice leaves one copy: the partition is replaced, so it is safe to
run again."""
import sys

from pyspark.sql import SparkSession

day = sys.argv[1] if len(sys.argv) > 1 else "2026-03-01"
spark = SparkSession.builder.appName("iceberg_load").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sales")
spark.sql("CREATE TABLE IF NOT EXISTS lake.sales.orders (id BIGINT, amount DOUBLE, day STRING) "
          "USING iceberg PARTITIONED BY (day)")
spark.sql(f"SELECT id, id * 1.5 AS amount, '{day}' AS day FROM range(1000)") \
    .writeTo("lake.sales.orders").overwritePartitions()
print("rows for", day, spark.sql(f"SELECT count(*) FROM lake.sales.orders WHERE day = '{day}'").first()[0])
spark.stop()
