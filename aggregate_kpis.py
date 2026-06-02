# =============================================================================
# GOLD LAYER — KPI Aggregation for BI & Reporting
# Project  : Sales & Marketing Analytics Pipeline
# Author   : Mohd Shahrukh
# GitHub   : https://github.com/mohdshahrukh61
# =============================================================================
# Description:
#   Reads Silver Delta Table and computes business KPIs:
#   - Campaign ROI
#   - Customer Lifetime Value (LTV)
#   - Regional Sales Trends (MoM)
#   Writes optimized Delta Tables for Power BI consumption.
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as _sum, count, round as _round,
    month, year, current_timestamp, lit,
    lag, when
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("Gold_KPI_Sales_Marketing") \
    .getOrCreate()

# ── Config ────────────────────────────────────────────────────────────────────
SILVER_TABLE         = "silver.sales_clean"
GOLD_PATH_CAMPAIGN   = "abfss://gold@<your_storage>.dfs.core.windows.net/campaign_roi/"
GOLD_PATH_LTV        = "abfss://gold@<your_storage>.dfs.core.windows.net/customer_ltv/"
GOLD_PATH_REGIONAL   = "abfss://gold@<your_storage>.dfs.core.windows.net/regional_trends/"

# ── Read Silver ───────────────────────────────────────────────────────────────
print(">>> [GOLD] Reading Silver layer...")
df = spark.read.format("delta").table(SILVER_TABLE)

# ─────────────────────────────────────────────────────────────────────────────
# KPI 1: Campaign ROI
# ROI = (Total Sales - Marketing Spend) / Marketing Spend * 100
# ─────────────────────────────────────────────────────────────────────────────
print(">>> [GOLD] Computing Campaign ROI...")

df_campaign_roi = df.groupBy("campaign_id") \
    .agg(
        _sum("sale_amount").alias("total_sales"),
        _sum("marketing_spend").alias("total_marketing_spend"),
        count("order_id").alias("total_orders")
    ) \
    .withColumn("campaign_roi_pct",
        _round(
            (col("total_sales") - col("total_marketing_spend"))
            / col("total_marketing_spend") * 100,
        2)) \
    .withColumn("gold_timestamp", current_timestamp()) \
    .orderBy(col("campaign_roi_pct").desc())

df_campaign_roi.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(GOLD_PATH_CAMPAIGN)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.campaign_roi
    USING DELTA LOCATION '{GOLD_PATH_CAMPAIGN}'
""")
print(">>> [GOLD] Campaign ROI table written.")

# ─────────────────────────────────────────────────────────────────────────────
# KPI 2: Customer Lifetime Value (LTV)
# LTV = Total revenue per customer across all orders
# ─────────────────────────────────────────────────────────────────────────────
print(">>> [GOLD] Computing Customer LTV...")

df_ltv = df.groupBy("customer_id") \
    .agg(
        _sum("sale_amount").alias("lifetime_value"),
        count("order_id").alias("total_orders"),
        _round(_sum("sale_amount") / count("order_id"), 2).alias("avg_order_value")
    ) \
    .withColumn("ltv_segment",
        when(col("lifetime_value") >= 10000, lit("High"))
        .when(col("lifetime_value") >= 5000,  lit("Medium"))
        .otherwise(lit("Low"))) \
    .withColumn("gold_timestamp", current_timestamp()) \
    .orderBy(col("lifetime_value").desc())

df_ltv.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(GOLD_PATH_LTV)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.customer_ltv
    USING DELTA LOCATION '{GOLD_PATH_LTV}'
""")
print(">>> [GOLD] Customer LTV table written.")

# ─────────────────────────────────────────────────────────────────────────────
# KPI 3: Regional Sales Trends (Month-over-Month)
# ─────────────────────────────────────────────────────────────────────────────
print(">>> [GOLD] Computing Regional Sales Trends (MoM)...")

df_regional = df \
    .withColumn("sale_month", month(col("order_date"))) \
    .withColumn("sale_year",  year(col("order_date"))) \
    .groupBy("region", "sale_year", "sale_month") \
    .agg(
        _sum("sale_amount").alias("monthly_sales"),
        count("order_id").alias("total_orders")
    )

window_spec = Window.partitionBy("region").orderBy("sale_year", "sale_month")

df_regional_mom = df_regional \
    .withColumn("prev_month_sales", lag("monthly_sales", 1).over(window_spec)) \
    .withColumn("mom_growth_pct",
        _round(
            (col("monthly_sales") - col("prev_month_sales"))
            / col("prev_month_sales") * 100,
        2)) \
    .withColumn("gold_timestamp", current_timestamp())

df_regional_mom.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("region") \
    .save(GOLD_PATH_REGIONAL)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.regional_sales_trends
    USING DELTA LOCATION '{GOLD_PATH_REGIONAL}'
""")
print(">>> [GOLD] Regional Sales Trends table written.")

# ── Optimize Gold Tables (Z-Ordering) ────────────────────────────────────────
print(">>> [GOLD] Optimizing Delta Tables with Z-Ordering...")
spark.sql("OPTIMIZE gold.campaign_roi ZORDER BY (campaign_id)")
spark.sql("OPTIMIZE gold.customer_ltv ZORDER BY (customer_id)")
spark.sql("OPTIMIZE gold.regional_sales_trends ZORDER BY (region, sale_year, sale_month)")

print(">>> [GOLD] All KPI tables ready for BI consumption.")
print(">>> [GOLD] Gold layer complete.")
