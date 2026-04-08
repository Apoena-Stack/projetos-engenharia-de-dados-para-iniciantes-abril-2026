# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Raw Ingestion
# MAGIC **Objetivo:** Ler os CSVs da Olist (landing zone) e gravar como Delta na camada `raw`,
# MAGIC sem nenhuma transformação — preservando exatamente o schema original.
# MAGIC
# MAGIC Cada tabela recebe apenas duas colunas de auditoria:
# MAGIC - `_ingested_at`: timestamp de ingestão
# MAGIC - `_source_file`: nome do arquivo de origem

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuração

# COMMAND ----------

CATALOG   = "olist"
DATA_PATH = "/Volumes/olist/raw/landing"   # Ajuste se usar DBFS legado

# Mapeamento: nome da tabela destino → nome do arquivo CSV
RAW_TABLES = {
    "olist_orders":               "olist_orders_dataset.csv",
    "olist_order_items":          "olist_order_items_dataset.csv",
    "olist_order_payments":       "olist_order_payments_dataset.csv",
    "olist_order_reviews":        "olist_order_reviews_dataset.csv",
    "olist_customers":            "olist_customers_dataset.csv",
    "olist_sellers":              "olist_sellers_dataset.csv",
    "olist_products":             "olist_products_dataset.csv",
    "olist_category_translation": "product_category_name_translation.csv",
    "olist_geolocation":          "olist_geolocation_dataset.csv",
}

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingestão — CSV → Delta Raw

# COMMAND ----------

from pyspark.sql import functions as F

errors = []

for table_name, file_name in RAW_TABLES.items():
    file_path = f"{DATA_PATH}/{file_name}"
    print(f"\n{'─'*60}")
    print(f"Ingerindo: {file_name} → raw.{table_name}")

    try:
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("encoding", "UTF-8")
            .csv(file_path)
        )

        # Colunas de auditoria
        df = (
            df
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(file_name))
        )

        row_count = df.count()

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"raw.{table_name}")
        )

        print(f"  OK | {row_count:,} linhas | {len(df.columns)} colunas")

    except Exception as e:
        errors.append((table_name, str(e)))
        print(f"  ERRO: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo

# COMMAND ----------

print(f"\n{'='*60}")
print("RESUMO DA INGESTÃO RAW")
print(f"{'='*60}")
spark.sql("SHOW TABLES IN raw").show(truncate=False)

if errors:
    print(f"\n⚠ {len(errors)} tabela(s) com erro:")
    for t, e in errors:
        print(f"  - {t}: {e}")
else:
    print("\nTodas as tabelas ingeridas com sucesso.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação rápida — amostra de cada tabela

# COMMAND ----------

for table_name in RAW_TABLES:
    print(f"\n=== raw.{table_name} ===")
    spark.sql(f"SELECT * FROM raw.{table_name} LIMIT 3").show(truncate=True)
