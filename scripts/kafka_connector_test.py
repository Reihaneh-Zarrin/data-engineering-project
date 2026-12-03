from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("KafkaConnectorTest")
    .master("local[*]")
    .getOrCreate()
)

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:19092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

print("Kafka Connector works!")
print("Messages in orders:", df.count())

spark.stop()
