from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("VerifyFinalOrders")
    .master("local[*]")
    .getOrCreate()
)

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/tmp/final_orders")
)

duplicates = (
    orders
    .groupBy("order_id")
    .agg(count("*").alias("records"))
    .filter(col("records") > 1)
)

print("Final order count:", orders.count())
print("Duplicate order IDs:", duplicates.count())

spark.stop()
