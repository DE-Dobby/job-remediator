"""A job that works steadily and would take longer than the task's execution_timeout:
sixty tasks of five seconds each on two cores."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("slow_tasks").getOrCreate()
spark.range(60, numPartitions=60).selectExpr("reflect('java.lang.Thread', 'sleep', 5000L) AS r").collect()
spark.stop()
