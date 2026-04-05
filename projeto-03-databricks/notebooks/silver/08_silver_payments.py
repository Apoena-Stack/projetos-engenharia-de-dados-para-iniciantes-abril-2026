# Databricks notebook source
# MAGIC %md
# MAGIC # 08 — Silver: Order Payments
# MAGIC Taxonomia, deduplicação, validação de valores positivos.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Shared/olist/utils")

from pyspark.sql import functions as F
from utils.taxonomy import apply_taxonomy
from utils.quality import deduplicate, assert_no_nulls, assert_range, quality_report
from utils.catalog import register_table_metadata

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

df = spark.table("bronze.olist_order_payments")
print(f"Bronze rows: {df.count():,}")

df = apply_taxonomy(df, "order_payments")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade

# COMMAND ----------

df = deduplicate(df, subset=["ord_id", "pay_seq_id"])
df = assert_no_nulls(df, ["ord_id", "pay_type_cd", "pay_value_amt"], raise_on_fail=False)

# Valor deve ser >= 0
df = assert_range(df, "pay_value_amt", 0, 99_999, raise_on_fail=False)
df = assert_range(df, "pay_installments_qty", 0, 24, raise_on_fail=False)

# Normalizar tipo de pagamento
df = df.withColumn("pay_type_cd", F.lower(F.trim(F.col("pay_type_cd"))))

quality_report(df, "silver.order_payments")

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])
df = df.withColumn("silver_processed_at", F.current_timestamp())

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.order_payments")
)

print(f"silver.order_payments gravado: {df.count():,} linhas")

# COMMAND ----------

register_table_metadata(spark, CATALOG, "silver.order_payments")

spark.sql("""
    SELECT pay_type_cd, COUNT(DISTINCT ord_id) AS orders, ROUND(SUM(pay_value_amt), 2) AS total_amt
    FROM silver.order_payments
    GROUP BY 1 ORDER BY 2 DESC
""").show()
