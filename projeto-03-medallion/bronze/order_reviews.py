# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Bronze — order_reviews
# MAGIC
# MAGIC **Responsabilidade:** Ler o CSV bruto e persistir como Delta Lake sem transformações.
# MAGIC Adiciona metadados de ingestão (`_ingestion_at`, `_source_file`).
# MAGIC
# MAGIC > ⚠️ **Atenção ao parsing:** `review_comment_title` e `review_comment_message` são texto
# MAGIC > livre — contêm vírgulas, aspas e quebras de linha. Opções especiais de leitura são
# MAGIC > necessárias para evitar vazamento de conteúdo entre colunas.

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

TABLE = "order_reviews"
csv_path = f"{RAW_PATH}/{OLIST_SOURCES[TABLE]}"

print(f"Lendo: {csv_path}")

# COMMAND ----------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("encoding", "UTF-8")
    # Campos de texto livre (review_comment_title, review_comment_message)
    # contêm vírgulas, aspas e quebras de linha — opções abaixo evitam
    # vazamento de conteúdo entre colunas.
    .option("multiLine", "true")   # lida com \n dentro de campos
    .option("quote", '"')          # delimitador de campo textual
    .option("escape", '"')         # escapa aspas internas ("" → ")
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
