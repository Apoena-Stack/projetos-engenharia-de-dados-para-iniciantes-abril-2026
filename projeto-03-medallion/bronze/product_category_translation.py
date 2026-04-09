# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Bronze — product_category_translation
# MAGIC
# MAGIC **Responsabilidade:** Ler o CSV bruto e persistir como Delta Lake sem transformações.
# MAGIC Adiciona metadados de ingestão (`_ingestion_at`, `_source_file`).

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

TABLE = "product_category_translation"
csv_path = f"{RAW_PATH}/{OLIST_SOURCES[TABLE]}"

print(f"Lendo: {csv_path}")

# COMMAND ----------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("encoding", "UTF-8")
    .csv(csv_path)
)

df = (
    df
    .withColumn("_ingestion_at", F.lit(datetime.now(timezone.utc).isoformat()))
    .withColumn("_source_file",  F.lit(OLIST_SOURCES[TABLE]))
)

print(f"Schema inferido:")
df.printSchema()

# COMMAND ----------

output_path = f"{BRONZE_PATH}/olist/{TABLE}"

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.{TABLE}")
)

count = spark.read.table(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.{TABLE}").count()
print(f"✅ Bronze '{TABLE}' salvo em {output_path} — {count:,} linhas")
