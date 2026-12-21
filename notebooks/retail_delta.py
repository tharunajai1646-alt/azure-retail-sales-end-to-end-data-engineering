# Databricks notebook source
# Adapted from the Azure Databricks export. Use an empty project directory.
import re
dbutils.widgets.text("root", "")
root = dbutils.widgets.get("root").strip().rstrip("/")
if not re.fullmatch(r"abfss://[a-z0-9-]+@[a-z0-9]+\.dfs\.core\.windows\.net/retail-sales", root):
    raise ValueError("Set root to the ADLS path printed by upload.ps1")

# Stage the repository CSVs as Bronze Parquet.
base = root + "/bronze/"
for name, folder in [("transaction", "transaction"), ("products", "product"),
                     ("stores", "store"), ("customers", "customer")]:
    raw = spark.read.option("header", True).csv(f"{root}/raw/{name}.csv")
    raw.write.mode("errorifexists").parquet(base + folder + "/")

# COMMAND ----------

df_transactions = spark.read.parquet(
    base + "transaction/"
)

df_products = spark.read.parquet(
    base + "product/"
)

df_stores = spark.read.parquet(
    base + "store/"
)

df_customers = spark.read.parquet(
    base + "customer/"
)

# COMMAND ----------

# DBTITLE 1,create silver layer - data cleaning
from pyspark.sql.functions import col

# Convert types and clean data
df_transactions = df_transactions.select(
    col("transaction_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("store_id").cast("int"),
    col("quantity").cast("int"),
    col("transaction_date").cast("date")
)

df_products = df_products.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double")
)

df_stores = df_stores.select(
    col("store_id").cast("int"),
    col("store_name"),
    col("location")
)

df_customers = df_customers.select(
        col("customer_id").cast("int").alias("customer_id")
).dropDuplicates(["customer_id"])

# COMMAND ----------

df_silver = df_transactions \
    .join(df_customers, "customer_id") \
    .join(df_products, "product_id") \
    .join(df_stores, "store_id") \
    .withColumn("total_amount", col("quantity") * col("price"))

# COMMAND ----------

silver_path = root + "/silver/retail_silver_cleaned/"
df_silver.write.format("delta").mode("errorifexists").save(silver_path)
silver_df = spark.read.format("delta").load(silver_path)

# COMMAND ----------

from pyspark.sql.functions import sum, countDistinct, avg

gold_df = silver_df.groupBy(
    "transaction_date",
    "product_id", "product_name", "category",
    "store_id", "store_name", "location"
).agg(
    sum("quantity").alias("total_quantity_sold"),
    sum("total_amount").alias("total_sales_amount"),
    countDistinct("transaction_id").alias("number_of_transactions"),
    avg("total_amount").alias("average_transaction_value")
)

# COMMAND ----------

from pyspark.sql import functions as F
# Compare the two money columns to cents because the original uses double.
def comparable(df):
    return df.select(*[
        F.col(c).cast("decimal(20,2)").alias(c)
        if c in ("total_sales_amount", "average_transaction_value") else F.col(c)
        for c in gold_df.columns
    ])

expected = (spark.read.schema(gold_df.schema).option("header", True)
            .option("enforceSchema", False).option("mode", "FAILFAST")
            .csv(root + "/expected/Final_data.csv"))
actual, reference = comparable(gold_df), comparable(expected)
if actual.exceptAll(reference).take(1) or reference.exceptAll(actual).take(1):
    raise ValueError("Gold output differs from Final_data.csv")
gold_path = root + "/gold/retail_gold_cleaned/"
gold_df.write.mode("errorifexists").format("delta").save(gold_path)
display(gold_df)
