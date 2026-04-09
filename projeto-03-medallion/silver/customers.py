# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — customers
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Deduplica por `customer_id`
# MAGIC - Normaliza `customer_city` (lower + trim) e `customer_state` (upper + trim)
# MAGIC - Remove registros sem `customer_id`

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F

TABLE = "customers"
bronze_path = f"{BRONZE_PATH}/{TABLE}"
silver_path = f"{SILVER_PATH}/{TABLE}"

df = spark.read.format("delta").load(bronze_path)
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_silver = (
    df
    .filter(F.col("customer_id").isNotNull())
    .dropDuplicates(["customer_id"])
    .select(
        F.col("customer_id"),
        F.col("customer_unique_id"),
        F.trim(F.lower(F.col("customer_city"))).alias("customer_city"),
        F.trim(F.upper(F.col("customer_state"))).alias("customer_state"),
        F.trim(F.col("customer_zip_code_prefix")).alias("zip_code_prefix"),
        F.col("_ingestion_at"),
    )
)

# COMMAND ----------

# MAGIC %md ## Validação rápida

# COMMAND ----------

display(df_silver.limit(5))
print(f"Silver: {df_silver.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Persistência

# COMMAND ----------

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_path)
)

print(f"✅ Silver '{TABLE}' salvo em {silver_path}")
