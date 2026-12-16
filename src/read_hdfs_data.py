
from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("Ecommerce_HDFS_Ingestion") \
    .master("local[1]") \
    .getOrCreate()

# HDFS source paths
customers_path = "hdfs://localhost:54310/ecommerce/raw/customers.csv"
products_path = "hdfs://localhost:54310/ecommerce/raw/products.csv"
orders_path = "hdfs://localhost:54310/ecommerce/raw/orders.csv"

# Read CSV files from HDFS
customers_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(customers_path)

products_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(products_path)

orders_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(orders_path)

# Display data
print("CUSTOMERS DATA")
customers_df.show(5)

print("PRODUCTS DATA")
products_df.show(5)

print("ORDERS DATA")
orders_df.show(5)

# Display schemas
customers_df.printSchema()
products_df.printSchema()
orders_df.printSchema()

# Record counts
print("Customers count:", customers_df.count())
print("Products count:", products_df.count())
print("Orders count:", orders_df.count())

spark.stop()
