from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Read_Processed_Data") \
    .master("local[1]") \
    .getOrCreate()

base_path = "hdfs://localhost:54310/ecommerce/processed/"

customers_df = spark.read.parquet(base_path + "customers")
products_df = spark.read.parquet(base_path + "products")
orders_df = spark.read.parquet(base_path + "orders")

print("CUSTOMERS DATA")
customers_df.show(5)

print("PRODUCTS DATA")
products_df.show(5)

print("ORDERS DATA")
orders_df.show(5)

spark.stop()