
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("Ecommerce_Data_Cleaning") \
    .master("local[1]") \
    .getOrCreate()

base_path = "hdfs://localhost:54310/ecommerce/raw/"

# Read raw data from HDFS
customers_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "customers.csv")
products_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "products.csv")
orders_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "orders.csv")

# Remove duplicate records
customers_clean = customers_df.dropDuplicates(["customer_id"])
products_clean = products_df.dropDuplicates(["product_id"])
orders_clean = orders_df.dropDuplicates(["order_id"])

# Remove null values
customers_clean = customers_clean.dropna(
    subset=["customer_id", "customer_name"]
)

products_clean = products_clean.dropna(
    subset=["product_id", "product_name", "price"]
)

orders_clean = orders_clean.dropna(
    subset=["order_id", "customer_id", "product_id", "quantity"]
)

# Remove invalid values
orders_clean = orders_clean.filter(
    (col("quantity") > 0) &
    (col("customer_id") > 0) &
    (col("product_id") > 0)
)

# Save cleaned data in HDFS Processed layer
customers_clean.write.mode("overwrite").parquet(
    "hdfs://localhost:54310/ecommerce/processed/customers"
)

products_clean.write.mode("overwrite").parquet(
    "hdfs://localhost:54310/ecommerce/processed/products"
)

orders_clean.write.mode("overwrite").parquet(
    "hdfs://localhost:54310/ecommerce/processed/orders"
)

print("CLEANED DATA SAVED SUCCESSFULLY")

print("Customers:", customers_clean.count())
print("Products:", products_clean.count())
print("Orders:", orders_clean.count())

spark.stop()
