# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — sellers
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Normaliza `seller_city` (lower + trim) e `seller_state` (upper + trim)
# MAGIC - Deduplica por `seller_id`

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F

TABLE = "sellers"
bronze_path = f"{BRONZE_PATH}/{TABLE}"
silver_path = f"{SILVER_PATH}/{TABLE}"

df = spark.read.format("delta").load(bronze_path)
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_silver = (
    df
    .select(
        F.col("seller_id"),
        F.trim(F.lower(F.col("seller_city"))).alias("seller_city"),
        F.trim(F.upper(F.col("seller_state"))).alias("seller_state"),
        F.trim(F.col("seller_zip_code_prefix")).alias("zip_code_prefix"),
    )
    .dropDuplicates(["seller_id"])
)

# COMMAND ----------

# MAGIC %md ## Distribuição por estado

# COMMAND ----------

display(df_silver.groupBy("seller_state").count().orderBy(F.desc("count")).limit(10))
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
