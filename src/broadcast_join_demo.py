from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, sum

spark = SparkSession.builder \
    .appName("BroadcastJoinDemo") \
    .getOrCreate()

# Read orders
orders_df = spark.read.parquet(
    "hdfs://localhost:54310/ecommerce/processed/orders"
)

# Read products
products_df = spark.read.parquet(
    "hdfs://localhost:54310/ecommerce/processed/products"
)

# Broadcast the small products table
result_df = orders_df.join(
    broadcast(products_df),
    "product_id",
    "inner"
)

# Calculate revenue by product
revenue_df = result_df.groupBy("product_id") \
    .agg(sum("quantity").alias("total_quantity"))

revenue_df.show()

print("TOTAL RESULT RECORDS:", revenue_df.count())

spark.stop()