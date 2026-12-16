
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Partition_Demo") \
    .master("local[1]") \
    .getOrCreate()

# Read processed orders from HDFS
orders_path = "hdfs://localhost:54310/ecommerce/processed/orders"

orders_df = spark.read.parquet(orders_path)

# Check total records
print("TOTAL ORDER RECORDS:", orders_df.count())

# Check number of partitions
print("NUMBER OF PARTITIONS:", orders_df.rdd.getNumPartitions())

spark.stop()
