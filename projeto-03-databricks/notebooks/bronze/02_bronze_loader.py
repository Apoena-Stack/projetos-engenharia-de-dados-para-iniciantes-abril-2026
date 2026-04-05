# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Bronze Loader
# MAGIC **Objetivo:** Promover dados da camada `raw` para `bronze` aplicando:
# MAGIC - Cast mínimo de tipos (timestamps óbvios, inteiros)
# MAGIC - Adição de coluna `bronze_loaded_at`
# MAGIC - Particionamento por data de ingestão (`_ingested_dt`)
# MAGIC - Relação **1:1** com cada tabela de origem (sem joins, sem transformações de negócio)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuração

# COMMAND ----------

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Definição das tabelas Bronze

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, IntegerType, DoubleType

# Para cada tabela raw: lista de colunas a fazer cast mínimo
# Formato: { "raw_table": [(col_name, new_type), ...] }
BRONZE_CASTS = {
    "olist_orders": [
        ("order_purchase_timestamp",       TimestampType()),
        ("order_approved_at",              TimestampType()),
        ("order_delivered_carrier_date",   TimestampType()),
        ("order_delivered_customer_date",  TimestampType()),
        ("order_estimated_delivery_date",  TimestampType()),
    ],
    "olist_order_items": [
        ("order_item_id",       IntegerType()),
        ("price",               DoubleType()),
        ("freight_value",       DoubleType()),
        ("shipping_limit_date", TimestampType()),
    ],
    "olist_order_payments": [
        ("payment_sequential",    IntegerType()),
        ("payment_installments",  IntegerType()),
        ("payment_value",         DoubleType()),
    ],
    "olist_order_reviews": [
        ("review_score",              IntegerType()),
        ("review_creation_date",      TimestampType()),
        ("review_answer_timestamp",   TimestampType()),
    ],
    "olist_geolocation": [
        ("geolocation_lat", DoubleType()),
        ("geolocation_lng", DoubleType()),
    ],
    "olist_products": [
        ("product_name_lenght",         IntegerType()),
        ("product_description_lenght",  IntegerType()),
        ("product_photos_qty",          IntegerType()),
        ("product_weight_g",            DoubleType()),
        ("product_length_cm",           DoubleType()),
        ("product_height_cm",           DoubleType()),
        ("product_width_cm",            DoubleType()),
    ],
    # Sem casts adicionais para customers, sellers, category_translation
    "olist_customers":            [],
    "olist_sellers":              [],
    "olist_category_translation": [],
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga Bronze

# COMMAND ----------

errors = []

for raw_table, casts in BRONZE_CASTS.items():
    bronze_table = raw_table  # mesmo nome, schema diferente
    print(f"\n{'─'*60}")
    print(f"raw.{raw_table} → bronze.{bronze_table}")

    try:
        df = spark.table(f"raw.{raw_table}")

        # Aplicar casts mínimos
        for col_name, dtype in casts:
            if col_name in df.columns:
                df = df.withColumn(col_name, F.col(col_name).cast(dtype))

        # Coluna de auditoria bronze
        df = df.withColumn("bronze_loaded_at", F.current_timestamp())

        # Coluna de particionamento
        df = df.withColumn(
            "_ingested_dt",
            F.to_date(F.col("_ingested_at"))
        )

        row_count = df.count()

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("_ingested_dt")
            .saveAsTable(f"bronze.{bronze_table}")
        )

        print(f"  OK | {row_count:,} linhas | particionado por _ingested_dt")

    except Exception as e:
        errors.append((raw_table, str(e)))
        print(f"  ERRO: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo

# COMMAND ----------

print(f"\n{'='*60}")
print("RESUMO BRONZE")
spark.sql("SHOW TABLES IN bronze").show(truncate=False)

if errors:
    print(f"\n⚠ {len(errors)} tabela(s) com erro:")
    for t, e in errors:
        print(f"  - {t}: {e}")
else:
    print("\nCarga Bronze concluída sem erros.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema de cada tabela Bronze

# COMMAND ----------

for raw_table in BRONZE_CASTS:
    print(f"\n=== bronze.{raw_table} ===")
    spark.sql(f"DESCRIBE bronze.{raw_table}").show(50, truncate=False)
