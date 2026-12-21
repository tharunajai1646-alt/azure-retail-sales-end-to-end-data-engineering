# Databricks notebook source
# MAGIC %md
# MAGIC # Retail sales
# MAGIC Reconstructed from the four source CSVs and the supplied report extract.
# MAGIC Set root to a dedicated ADLS Gen2 project directory.

# COMMAND ----------
from pyspark.sql import functions as F
import re

dbutils.widgets.text("root", "")
root = dbutils.widgets.get("root").strip().rstrip("/")
if not re.fullmatch(r"abfss://[a-z0-9-]+@[a-z0-9]+\.dfs\.core\.windows\.net/retail-sales", root):
    raise ValueError("Expected abfss://container@account.dfs.core.windows.net/retail-sales")

def read_csv(path, schema):
    return (spark.read.schema(schema).option("header", True)
            .option("enforceSchema", False).option("mode", "FAILFAST")
            .csv(f"{root}/{path}.csv"))

def check_keys(df, key):
    if df.filter(F.col(key).isNull()).take(1) or df.groupBy(key).count().filter("count > 1").take(1):
        raise ValueError(f"Missing or duplicate {key}")

# COMMAND ----------
sales = read_csv("raw/transaction", "transaction_id INT, customer_id INT, product_id INT, store_id INT, quantity INT, transaction_date DATE")
products = read_csv("raw/products", "product_id INT, product_name STRING, category STRING, price DECIMAL(14,2)")
stores = read_csv("raw/stores", "store_id INT, store_name STRING, location STRING")
customers = read_csv("raw/customers", "customer_id INT")

check_keys(sales, "transaction_id")
if not sales.take(1) or sales.filter("quantity IS NULL OR quantity <= 0 OR transaction_date IS NULL").take(1):
    raise ValueError("Empty or invalid transactions")
if products.filter("price IS NULL OR price < 0").take(1):
    raise ValueError("Invalid price")
for dim, key in [(customers, "customer_id"), (products, "product_id"), (stores, "store_id")]:
    check_keys(dim, key)
    if sales.join(dim, key, "left_anti").take(1):
        raise ValueError(f"Unknown {key}")

# COMMAND ----------
enriched = (sales.join(products, "product_id").join(stores, "store_id")
            .withColumn("amount", F.col("quantity") * F.col("price"))
            .drop("customer_id"))
keys = ["transaction_date", "product_id", "product_name", "category",
        "store_id", "store_name", "location"]
result = enriched.groupBy(*keys).agg(
    F.sum("quantity").alias("total_quantity_sold"),
    F.sum("amount").cast("decimal(20,2)").alias("total_sales_amount"),
    F.count("*").alias("number_of_transactions"),
    F.avg("amount").cast("decimal(20,2)").alias("average_transaction_value")
)

# COMMAND ----------
expected = read_csv("expected/Final_data", result.schema)
if result.exceptAll(expected).take(1) or expected.exceptAll(result).take(1):
    raise ValueError("Output differs from the reference extract")
result.write.mode("errorifexists").parquet(f"{root}/gold/sales")
display(result.orderBy(*keys))
