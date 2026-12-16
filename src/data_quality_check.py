
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

# Create Spark session
spark = SparkSession.builder \
    .appName("Ecommerce_Data_Quality") \
    .master("local[1]") \
    .getOrCreate()

# Read data from HDFS
base_path = "hdfs://localhost:54310/ecommerce/raw/"

customers_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "customers.csv")
products_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "products.csv")
orders_df = spark.read.option("header", "true").option("inferSchema", "true").csv(base_path + "orders.csv")

# 1. Check total records
print("Customers:", customers_df.count())
print("Products:", products_df.count())
print("Orders:", orders_df.count())

# 2. Check null values in orders
print("NULL VALUES IN ORDERS")

orders_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in orders_df.columns
]).show()

# 3. Check duplicate order IDs
print("DUPLICATE ORDER IDs")

duplicate_orders = orders_df.groupBy("order_id") \
    .count() \
    .filter(col("count") > 1)

duplicate_orders.show(10)

# 4. Check invalid customer IDs
print("INVALID CUSTOMER IDs")

invalid_customers = orders_df.join(
    customers_df.select("customer_id"),
    "customer_id",
    "left_anti"
)

print("Invalid customer records:", invalid_customers.count())

# 5. Check invalid product IDs
print("INVALID PRODUCT IDs")

invalid_products = orders_df.join(
    products_df.select("product_id"),
    "product_id",
    "left_anti"
)

print("Invalid product records:", invalid_products.count())

spark.stop()
