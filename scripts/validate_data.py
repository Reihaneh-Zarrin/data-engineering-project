from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MohaymenDataValidation")
    .master("local[*]")
    .getOrCreate()
)

data_path = "/opt/spark/data"

customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .csv(f"{data_path}/customers.csv")
)

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .csv(f"{data_path}/products.csv")
)

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .csv(f"{data_path}/orders.csv")
)

print("=== Record Counts ===")
print(f"Customers: {customers.count()}")
print(f"Products: {products.count()}")
print(f"Orders: {orders.count()}")

invalid_customers = orders.join(
    customers.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

invalid_products = orders.join(
    products.select("product_id"),
    on="product_id",
    how="left_anti"
)

print("\n=== Foreign Key Validation ===")
print(f"Orders with invalid customer_id: {invalid_customers.count()}")
print(f"Orders with invalid product_id: {invalid_products.count()}")

spark.stop()
