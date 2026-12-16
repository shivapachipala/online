
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Repartition_Demo") \
    .master("local[1]") \
    .getOrCreate()

orders_path = "hdfs://localhost:54310/ecommerce/processed/orders"

orders_df = spark.read.parquet(orders_path)

print("TOTAL RECORDS:", orders_df.count())

print("ORIGINAL PARTITIONS:",
      orders_df.rdd.getNumPartitions())

# Increase partitions from 7 to 4
repartitioned_df = orders_df.repartition(4)

print("AFTER REPARTITION:",
      repartitioned_df.rdd.getNumPartitions())

# Reduce partitions from 7 to 3
coalesced_df = orders_df.coalesce(3)

print("AFTER COALESCE:",
      coalesced_df.rdd.getNumPartitions())

spark.stop()
