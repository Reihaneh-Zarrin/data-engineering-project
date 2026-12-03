
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, lit, row_number
)
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("BuildFinalOrders")
    .master("local[*]")
    .getOrCreate()
)

# Schema of the JSON messages in Kafka
schema = StructType([
    StructField("op", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("created_at", StringType(), True)
])


# 1. Read initial orders from Kafka
initial_messages = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:19092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

initial_orders = (
    initial_messages
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("sequence", lit(-1).cast("long"))
)


# 2. Read change events from Kafka
change_messages = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:19092")
    .option("subscribe", "order-changes")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

changes = (
    change_messages
    .select(
        from_json(col("value").cast("string"), schema).alias("data"),
        col("offset")
    )
    .select("data.*", col("offset").alias("sequence"))
)


# 3. Combine initial orders and change events
all_events = initial_orders.unionByName(changes)


# 4. Find the latest event for each order
window = (
    Window
    .partitionBy("order_id")
    .orderBy(col("sequence").desc())
)

latest_events = (
    all_events
    .withColumn("row_number", row_number().over(window))
    .filter(col("row_number") == 1)
)


# 5. Remove deleted orders
final_orders = (
    latest_events
    .filter(col("op").isNull() | (col("op") != "d"))
    .select(
        col("order_id").cast("int"),
        col("customer_id").cast("int"),
        col("product_id").cast("int"),
        col("quantity").cast("int"),
        col("status"),
        col("amount").cast("double"),
        col("created_at")
    )
)


# 6. Save final orders
output_path = "/tmp/final_orders"

final_orders.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(output_path)

print("Initial orders:", initial_orders.count())
print("Change events:", changes.count())
print("Final orders:", final_orders.count())
print("Final orders saved to:", output_path)

spark.stop()
