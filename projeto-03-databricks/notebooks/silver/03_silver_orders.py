# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Silver: Orders
# MAGIC Aplica taxonomia de colunas, casts definitivos, deduplicação
# MAGIC e validações de qualidade. Registra metadados no Unity Catalog.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Shared/olist/utils")  # ajuste ao caminho do seu repo

from pyspark.sql import functions as F
from utils.taxonomy import apply_taxonomy
from utils.quality import deduplicate, assert_no_nulls, assert_allowed_values, quality_report
from utils.catalog import register_table_metadata

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leitura Bronze

# COMMAND ----------

df = spark.table("bronze.olist_orders")
print(f"Bronze rows: {df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aplicar Taxonomia (rename + cast)

# COMMAND ----------

df = apply_taxonomy(df, "orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade de Dados

# COMMAND ----------

# Deduplicar por chave primária
df = deduplicate(df, subset=["ord_id"])

# Nulos críticos
df = assert_no_nulls(df, ["ord_id", "cust_id", "ord_status_cd", "ord_purchase_at"], raise_on_fail=False)

# Status válidos
VALID_STATUSES = [
    "created", "approved", "invoiced", "processing",
    "shipped", "delivered", "canceled", "unavailable",
]
df = assert_allowed_values(df, "ord_status_cd", VALID_STATUSES, raise_on_fail=False)

quality_report(df, "silver.orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remover colunas de auditoria raw/bronze na Silver

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])

# Adicionar timestamp silver
df = df.withColumn("silver_processed_at", F.current_timestamp())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravar Silver

# COMMAND ----------

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.orders")
)

print(f"silver.orders gravado: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Registrar Metadados Unity Catalog

# COMMAND ----------

register_table_metadata(spark, CATALOG, "silver.orders")
print("Metadados registrados.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação Final

# COMMAND ----------

spark.sql("SELECT ord_status_cd, COUNT(*) AS qty FROM silver.orders GROUP BY 1 ORDER BY 2 DESC").show()
spark.sql("SELECT MIN(ord_purchase_at), MAX(ord_purchase_at) FROM silver.orders").show()
