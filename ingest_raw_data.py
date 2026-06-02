# =============================================================================
# BRONZE LAYER — Raw Data Ingestion
# Project  : Sales & Marketing Analytics Pipeline
# Author   : Mohd Shahrukh
# GitHub   : https://github.com/mohdshahrukh61
# =============================================================================
# Description:
#   Ingests raw CSV/JSON data from CRM and ERP systems into ADLS Gen2
#   and stores as Delta Tables with ingestion metadata.
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, input_file_name
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("Bronze_Ingest_Sales_Marketing") \
    .getOrCreate()

# ── Config ────────────────────────────────────────────────────────────────────
ADLS_RAW_PATH      = "abfss://raw@<your_storage>.dfs.core.windows.net/sales/"
BRONZE_DELTA_PATH  = "abfss://bronze@<your_storage>.dfs.core.windows.net/sales_raw/"
BRONZE_TABLE_NAME  = "bronze.sales_raw"

# ── Schema Definition ─────────────────────────────────────────────────────────
sales_schema = StructType([
    StructField("order_id",        StringType(),  True),
    StructField("customer_id",     StringType(),  True),
    StructField("product_id",      StringType(),  True),
    StructField("region",          StringType(),  True),
    StructField("campaign_id",     StringType(),  True),
    StructField("sale_amount",     DoubleType(),  True),
    StructField("marketing_spend", DoubleType(),  True),
    StructField("order_date",      DateType(),    True),
    StructField("sales_rep",       StringType(),  True),
])

# ── Ingest Raw CSV from ADLS Gen2 ─────────────────────────────────────────────
print(">>> [BRONZE] Reading raw sales data from ADLS Gen2...")

df_raw = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .schema(sales_schema) \
    .csv(ADLS_RAW_PATH)

# ── Add Metadata Columns ──────────────────────────────────────────────────────
df_bronze = df_raw \
    .withColumn("ingestion_timestamp", current_timestamp()) \
    .withColumn("source_file",         input_file_name()) \
    .withColumn("layer",               lit("bronze"))

# ── Data Quality Check — Row Count ───────────────────────────────────────────
row_count = df_bronze.count()
print(f">>> [BRONZE] Records ingested: {row_count}")

if row_count == 0:
    raise ValueError("[BRONZE] ERROR: No records found in source. Aborting pipeline.")

# ── Write to Delta Table (Append Mode) ───────────────────────────────────────
print(">>> [BRONZE] Writing to Delta Table...")

df_bronze.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .save(BRONZE_DELTA_PATH)

# ── Register in Hive Metastore ────────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE_NAME}
    USING DELTA
    LOCATION '{BRONZE_DELTA_PATH}'
""")

print(f">>> [BRONZE] Successfully written to Delta Table: {BRONZE_TABLE_NAME}")
print(">>> [BRONZE] Ingestion complete.")
