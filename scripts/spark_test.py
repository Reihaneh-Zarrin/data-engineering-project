from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MohaymenDataProject")
    .master("local[*]")
    .getOrCreate()
)

customers = (
    spark.read
    .option("header", True)
    .option("encoding", "UTF-8")
    .option("multiLine", False)
    .option("inferSchema", True)
    .csv("/opt/spark/data/customers.csv")
)

print("Customer count:", customers.count())

customers.show(5)

spark.stop()
