
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, count

spark = SparkSession.builder \
    .appName("Ecommerce_Revenue_Aggregation") \
    .master("local[1]") \
    .getOrCreate()

base_path = "hdfs://localhost:54310/ecommerce/processed/"

# Read processed Parquet datasets
customers_df = spark.read.parquet(base_path + "customers")
products_df = spark.read.parquet(base_path + "products")
orders_df = spark.read.parquet(base_path + "orders")

# Join orders with customers and products
orders_customers_df = orders_df.join(
    customers_df, "customer_id", "inner"
)

final_df = orders_customers_df.join(
    products_df, "product_id", "inner"
)

# Calculate order amount
final_df = final_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

# Revenue by product
print("REVENUE BY PRODUCT")

revenue_by_product = final_df.groupBy(
    "product_id", "product_name"
).agg(
    spark_sum("total_amount").alias("total_revenue"),
    count("order_id").alias("total_orders")
).orderBy(
    col("total_revenue").desc()
)

revenue_by_product.show(10)

# Revenue by city
print("REVENUE BY CITY")

revenue_by_city = final_df.groupBy(
    "city"
).agg(
    spark_sum("total_amount").alias("total_revenue"),
    count("order_id").alias("total_orders")
).orderBy(
    col("total_revenue").desc()
)

revenue_by_city.show(10)

# Overall revenue
print("OVERALL REVENUE")
final_df.agg(
    spark_sum("total_amount").alias("overall_revenue")
).show()
# Save revenue reports to HDFS in Parquet format

revenue_by_product.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://localhost:54310/ecommerce/output/revenue_by_product")

revenue_by_city.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://localhost:54310/ecommerce/output/revenue_by_city")

print("REVENUE REPORTS SAVED SUCCESSFULLY")

spark.stop()
