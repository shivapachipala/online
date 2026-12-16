
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Cache_Demo") \
    .master("local[1]") \
    .getOrCreate()

orders_path = "hdfs://localhost:54310/ecommerce/processed/orders"

orders_df = spark.read.parquet(orders_path)

# Cache the DataFrame
orders_df.cache()

# First action: reads data and populates cache
print("FIRST COUNT:", orders_df.count())

# Second action: reuses cached data
print("SECOND COUNT:", orders_df.count())

# Remove cached data
orders_df.unpersist()

spark.stop()
