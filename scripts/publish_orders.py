import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, to_json


spark = (
    SparkSession.builder
    .appName("PublishOrdersToKafka")
    .master("local[*]")
    .getOrCreate()
)

# Read orders while preserving their original CSV row order
rows = []

with open(
    "/opt/spark/data/orders.csv",
    encoding="utf-8-sig",
    newline=""
) as file:
    reader = csv.DictReader(file)

    for index, row in enumerate(reader):
        row["_row_order"] = index
        rows.append(row)

orders = spark.createDataFrame(rows)

# Convert fields to their appropriate data types
orders = orders.select(
    col("_row_order"),
    col("order_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("quantity").cast("int"),
    col("status"),
    col("amount").cast("double"),
    col("created_at")
)

# Prepare Kafka messages
messages = (
    orders
    .orderBy("_row_order")
    .coalesce(1)
    .select(
        col("order_id").cast("string").alias("key"),
        to_json(
            struct(
                "order_id",
                "customer_id",
                "product_id",
                "quantity",
                "status",
                "amount",
                "created_at"
            )
        ).alias("value")
    )
)

# Publish to Kafka
messages.write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:19092") \
    .option("topic", "orders") \
    .save()

print(f"Published {len(rows)} orders to Kafka.")

spark.stop()
