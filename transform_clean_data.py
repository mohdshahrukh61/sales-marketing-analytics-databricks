# =============================================================================
# SILVER LAYER — Data Cleansing & Transformation
# Project  : Sales & Marketing Analytics Pipeline
# Author   : Mohd Shahrukh
# GitHub   : https://github.com/mohdshahrukh61
# =============================================================================
# Description:
#   Reads Bronze Delta Table, applies cleansing, deduplication,
#   and enrichment. Writes clean data to Silver Delta Table.
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, upper, when, current_timestamp,
    lit, row_number, coalesce
)
from pyspark.sql.window import Window

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("Silver_Transform_Sales_Marketing") \
    .getOrCreate()

# ── Config ────────────────────────────────────────────────────────────────────
BRONZE_TABLE   = "bronze.sales_raw"
SILVER_PATH    = "abfss://silver@<your_storage>.dfs.core.windows.net/sales_clean/"
SILVER_TABLE   = "silver.sales_clean"

# ── Read Bronze Delta Table ───────────────────────────────────────────────────
print(">>> [SILVER] Reading from Bronze layer...")
df_bronze = spark.read.format("delta").table(BRONZE_TABLE)
print(f">>> [SILVER] Bronze records: {df_bronze.count()}")

# ── Step 1: Remove Nulls in Critical Columns ──────────────────────────────────
print(">>> [SILVER] Dropping nulls in critical columns...")
df_clean = df_bronze.dropna(subset=["order_id", "customer_id", "sale_amount", "order_date"])

# ── Step 2: Trim & Standardize String Columns ─────────────────────────────────
print(">>> [SILVER] Standardizing string columns...")
df_clean = df_clean \
    .withColumn("region",      upper(trim(col("region")))) \
    .withColumn("sales_rep",   trim(col("sales_rep"))) \
    .withColumn("campaign_id", trim(col("campaign_id")))

# ── Step 3: Fix Negative / Invalid Values ─────────────────────────────────────
print(">>> [SILVER] Fixing invalid numeric values...")
df_clean = df_clean \
    .withColumn("sale_amount",
        when(col("sale_amount") < 0, lit(0.0)).otherwise(col("sale_amount"))) \
    .withColumn("marketing_spend",
        when(col("marketing_spend") < 0, lit(0.0))
        .otherwise(coalesce(col("marketing_spend"), lit(0.0))))

# ── Step 4: Deduplication (keep latest record per order_id) ───────────────────
print(">>> [SILVER] Deduplicating records...")
window_spec = Window.partitionBy("order_id").orderBy(col("ingestion_timestamp").desc())

df_deduped = df_clean \
    .withColumn("row_num", row_number().over(window_spec)) \
    .filter(col("row_num") == 1) \
    .drop("row_num")

# ── Step 5: Add Silver Metadata ───────────────────────────────────────────────
df_silver = df_deduped \
    .withColumn("transformed_timestamp", current_timestamp()) \
    .withColumn("layer", lit("silver")) \
    .drop("source_file")

# ── Data Quality Report ───────────────────────────────────────────────────────
bronze_count = df_bronze.count()
silver_count = df_silver.count()
dropped      = bronze_count - silver_count
print(f">>> [SILVER] Bronze count  : {bronze_count}")
print(f">>> [SILVER] Silver count  : {silver_count}")
print(f">>> [SILVER] Records dropped (nulls/dupes): {dropped}")

# ── Write to Silver Delta Table ───────────────────────────────────────────────
print(">>> [SILVER] Writing to Silver Delta Table...")

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("region") \
    .save(SILVER_PATH)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
    USING DELTA
    LOCATION '{SILVER_PATH}'
""")

print(f">>> [SILVER] Successfully written to: {SILVER_TABLE}")
print(">>> [SILVER] Transformation complete.")
