from pyspark.sql import SparkSession
from pyspark import StorageLevel

spark = SparkSession.builder \
    .appName("PersistDemo") \
    .getOrCreate()

orders_df = spark.read.parquet(
    "hdfs://localhost:54310/ecommerce/processed/orders"
)

# Persist DataFrame in memory and disk
orders_df.persist(StorageLevel.MEMORY_AND_DISK)

print("TOTAL ORDERS:", orders_df.count())

orders_df.unpersist()

spark.stop()