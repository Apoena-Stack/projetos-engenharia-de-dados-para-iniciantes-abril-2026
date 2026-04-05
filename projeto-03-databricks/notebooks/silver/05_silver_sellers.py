# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Silver: Sellers
# MAGIC Taxonomia, deduplicação, normalização de cidade/UF.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Shared/olist/utils")

from pyspark.sql import functions as F
from utils.taxonomy import apply_taxonomy
from utils.quality import deduplicate, assert_no_nulls, quality_report
from utils.catalog import register_table_metadata

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

df = spark.table("bronze.olist_sellers")
print(f"Bronze rows: {df.count():,}")

df = apply_taxonomy(df, "sellers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade

# COMMAND ----------

df = deduplicate(df, subset=["seller_id"])
df = assert_no_nulls(df, ["seller_id", "seller_state_cd"], raise_on_fail=False)

df = df.withColumn("seller_state_cd", F.upper(F.trim(F.col("seller_state_cd"))))
df = df.withColumn("seller_city_nm",  F.lower(F.trim(F.col("seller_city_nm"))))
df = df.withColumn(
    "seller_zip_cd",
    F.lpad(F.col("seller_zip_cd").cast("string"), 5, "0")
)

quality_report(df, "silver.sellers")

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])
df = df.withColumn("silver_processed_at", F.current_timestamp())

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.sellers")
)

print(f"silver.sellers gravado: {df.count():,} linhas")

register_table_metadata(spark, CATALOG, "silver.sellers")

spark.sql("""
    SELECT seller_state_cd, COUNT(*) AS qty
    FROM silver.sellers
    GROUP BY 1 ORDER BY 2 DESC
""").show()
