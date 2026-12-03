import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, to_json


spark = (
    SparkSession.builder
    .appName("PublishChangesToKafka")
    .master("local[*]")
    .getOrCreate()
)

# Read changes in their original CSV order
rows = []

with open(
    "/opt/spark/data/changes.csv",
    encoding="utf-8-sig",
    newline=""
) as file:
    reader = csv.DictReader(file)

    for index, row in enumerate(reader):
        row["_row_order"] = index
        rows.append(row)

changes = spark.createDataFrame(rows)

# Prepare the Kafka messages
messages = (
    changes
    .orderBy("_row_order")
    .coalesce(1)
    .select(
        col("order_id").cast("string").alias("key"),
        to_json(
            struct(
                "op",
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
    .option("topic", "order-changes") \
    .save()

print(f"Published {len(rows)} changes to Kafka.")

spark.stop()
