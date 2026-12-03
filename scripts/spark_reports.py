
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum


# Create Spark session
spark = (
    SparkSession.builder
    .appName("SparkReports")
    .master("local[*]")
    .getOrCreate()
)

# 1. Read final orders generated from Kafka
orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/tmp/final_orders")
)

# 2. Read reference tables
customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .csv("/opt/spark/data/customers.csv")
)

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .csv("/opt/spark/data/products.csv")
)


# 3. Report 1: Total amount by order status
status_report = (
    orders
    .groupBy("status")
    .agg(
        spark_sum("amount").alias("total_amount")
    )
    .orderBy("status")
)

print("\n=== Report 1: Total Amount by Status ===")
status_report.show(truncate=False)


# 4. Join orders with customers
orders_with_customers = orders.join(
    customers,
    on="customer_id",
    how="inner"
)

# Report 2: Total amount by customer city
city_report = (
    orders_with_customers
    .groupBy("city")
    .agg(
        spark_sum("amount").alias("total_amount")
    )
    .orderBy("city")
)

print("\n=== Report 2: Total Amount by City ===")
city_report.show(truncate=False)


# 5. Join orders with products
orders_with_products = orders.join(
    products,
    on="product_id",
    how="inner"
)

# Report 3: Total amount by product name and category
product_report = (
    orders_with_products
    .groupBy("name", "category")
    .agg(
        spark_sum("amount").alias("total_amount")
    )
    .orderBy("name", "category")
)

print("\n=== Report 3: Total Amount by Product ===")
product_report.show(truncate=False)


# 6. Stop Spark
spark.stop()

