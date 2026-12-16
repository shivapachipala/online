
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Read_Revenue_Reports") \
    .master("local[1]") \
    .getOrCreate()

# HDFS report locations
product_path = "hdfs://localhost:54310/ecommerce/output/revenue_by_product"
city_path = "hdfs://localhost:54310/ecommerce/output/revenue_by_city"

# Read Parquet reports
product_revenue_df = spark.read.parquet(product_path)
city_revenue_df = spark.read.parquet(city_path)

# Display product revenue
print("REVENUE BY PRODUCT")
product_revenue_df.show(10, False)

print("PRODUCT REPORT COUNT:", product_revenue_df.count())

# Display city revenue
print("REVENUE BY CITY")
city_revenue_df.show(10, False)

print("CITY REPORT COUNT:", city_revenue_df.count())

spark.stop()
