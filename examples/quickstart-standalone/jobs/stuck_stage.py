"""A job whose first stage finishes and whose second never does: its tasks wait for ever."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("stuck_stage").getOrCreate()
spark.range(1000, numPartitions=8).count()
spark.range(4, numPartitions=4).selectExpr("reflect('java.lang.Thread', 'sleep', 3600000L) AS r").collect()
spark.stop()
