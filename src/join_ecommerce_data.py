
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("Ecommerce_Data_Join") \
    .master("local[1]") \
    .getOrCreate()

base_path = "hdfs://localhost:54310/ecommerce/processed/"

# Read processed Parquet datasets
customers_df = spark.read.parquet(base_path + "customers")
products_df = spark.read.parquet(base_path + "products")
orders_df = spark.read.parquet(base_path + "orders")

# Join orders with customers
orders_customers_df = orders_df.join(
    customers_df,
    "customer_id",
    "inner"
)

# Join with products
final_df = orders_customers_df.join(
    products_df,
    "product_id",
    "inner"
)

# Calculate total amount
final_df = final_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

# Select required columns
final_df = final_df.select(
    "order_id",
    "customer_id",
    "customer_name",
    "city",
    "product_id",
    "product_name",
    "quantity",
    "price",
    "total_amount"
)

print("FINAL JOINED ECOMMERCE DATA")
final_df.show(10)

print("TOTAL RECORDS:", final_df.count())

spark.stop()
