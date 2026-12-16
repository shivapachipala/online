
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    floor,
    rand,
    concat,
    lit,
    sum
)

# Create Spark Session
spark = SparkSession.builder \
    .appName("SaltingDemo") \
    .getOrCreate()

# --------------------------------------------------
# STEP 1: CREATE SAMPLE DATA
# --------------------------------------------------

data = []

# Normal customers
for i in range(1, 101):
    data.append(("C" + str(i), 1))

# One heavily repeated customer
for i in range(1000):
    data.append(("C999", 1))

df = spark.createDataFrame(
    data,
    ["customer_id", "order_count"]
)

print("ORIGINAL RECORD COUNT:", df.count())

print("ORIGINAL CUSTOMER DATA:")
df.groupBy("customer_id").count() \
    .orderBy(col("count").desc()) \
    .show(5)

# --------------------------------------------------
# STEP 2: ADD RANDOM SALT
# --------------------------------------------------

salted_df = df.withColumn(
    "salt",
    floor(rand() * 5)
)

# Create salted customer ID
salted_df = salted_df.withColumn(
    "salted_customer_id",
    concat(
        col("customer_id"),
        lit("_"),
        col("salt")
    )
)

print("SALTED DATA:")
salted_df.show(10)

# --------------------------------------------------
# STEP 3: PARTIAL AGGREGATION
# --------------------------------------------------

partial_result = salted_df.groupBy(
    "customer_id",
    "salt"
).agg(
    sum("order_count").alias("partial_orders")
)

print("PARTIAL AGGREGATION:")
partial_result.filter(
    col("customer_id") == "C999"
).orderBy(
    col("salt")
).show()

# --------------------------------------------------
# STEP 4: FINAL AGGREGATION
# --------------------------------------------------

final_result = partial_result.groupBy(
    "customer_id"
).agg(
    sum("partial_orders").alias("total_orders")
)

print("FINAL RESULT:")
final_result.orderBy(
    col("total_orders").desc()
).show(5)

# --------------------------------------------------
# STEP 5: VERIFY TOTAL RECORDS
# --------------------------------------------------

print(
    "FINAL TOTAL ORDERS:",
    final_result.agg(
        sum("total_orders")
    ).collect()[0][0]
)

# Stop Spark
spark.stop()
