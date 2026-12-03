from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("ReadOrdersFromKafka")
    .master("local[*]")
    .getOrCreate()
)

for topic in ["orders", "order-changes"]:

    messages = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "broker:19092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    print(f"\n=== Topic: {topic} ===")
    print("Message count:", messages.count())

    messages.selectExpr(
        "partition",
        "offset",
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS value"
    ).orderBy("partition", "offset").show(5, truncate=False)

spark.stop()
