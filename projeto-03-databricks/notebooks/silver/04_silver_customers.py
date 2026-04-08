# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Silver: Customers
# MAGIC Taxonomia, deduplicação por cust_id + cust_unique_id, normalização de UF.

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

# MAGIC %md
# MAGIC ## Leitura Bronze

# COMMAND ----------

df = spark.table("bronze.olist_customers")
print(f"Bronze rows: {df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Taxonomia

# COMMAND ----------

df = apply_taxonomy(df, "customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade

# COMMAND ----------

df = deduplicate(df, subset=["cust_id"])

df = assert_no_nulls(df, ["cust_id", "cust_unique_id", "cust_state_cd"], raise_on_fail=False)

# Normalizar estado para maiúsculo
df = df.withColumn("cust_state_cd", F.upper(F.trim(F.col("cust_state_cd"))))
df = df.withColumn("cust_city_nm",  F.lower(F.trim(F.col("cust_city_nm"))))

# Garantir ZIP como string de 5 dígitos
df = df.withColumn(
    "cust_zip_cd",
    F.lpad(F.col("cust_zip_cd").cast("string"), 5, "0")
)

quality_report(df, "silver.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remover auditoria + gravar

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])
df = df.withColumn("silver_processed_at", F.current_timestamp())

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.customers")
)

print(f"silver.customers gravado: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metadados & Validação

# COMMAND ----------

register_table_metadata(spark, CATALOG, "silver.customers")

spark.sql("""
    SELECT cust_state_cd, COUNT(*) AS qty
    FROM silver.customers
    GROUP BY 1 ORDER BY 2 DESC LIMIT 10
""").show()
