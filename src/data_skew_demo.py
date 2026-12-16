from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("DataSkewDemo") \
    .getOrCreate()

# Create sample data
data = []

# Normal customer records
for i in range(1, 101):
    data.append(("C" + str(i), 1))

# One heavily repeated customer
for i in range(1000):
    data.append(("C999", 1))

df = spark.createDataFrame(
    data,
    ["customer_id", "order_count"]
)

# Group records by customer
result_df = df.groupBy("customer_id").count()

result_df.orderBy(col("count").desc()).show(5)

print("TOTAL RECORDS:", df.count())

spark.stop()