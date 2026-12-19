from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("trivial").getOrCreate()
print("count:", spark.range(1000).count())
spark.stop()
