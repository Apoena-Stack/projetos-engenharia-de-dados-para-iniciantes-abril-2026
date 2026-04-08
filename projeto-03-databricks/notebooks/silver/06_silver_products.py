# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Silver: Products + Category Translation
# MAGIC Taxonomia, join com tradução de categorias, validação de dimensões físicas.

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

# MAGIC %md
# MAGIC ## Leitura e Taxonomia

# COMMAND ----------

df_products = apply_taxonomy(
    spark.table("bronze.olist_products"), "products"
)
df_cat = apply_taxonomy(
    spark.table("bronze.olist_category_translation"), "category_translation"
)

print(f"Products: {df_products.count():,} | Category Translation: {df_cat.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Join com tradução de categorias

# COMMAND ----------

df = df_products.join(df_cat, on="prod_category_nm", how="left")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade

# COMMAND ----------

df = deduplicate(df, subset=["prod_id"])
df = assert_no_nulls(df, ["prod_id"], raise_on_fail=False)

# Validar dimensões positivas onde existem
for col_name in ["prod_weight_g_qty", "prod_length_cm_qty", "prod_height_cm_qty", "prod_width_cm_qty"]:
    df = assert_range(df, col_name, 0, 999_999, raise_on_fail=False)

# Normalizar categoria
df = df.withColumn("prod_category_nm", F.lower(F.trim(F.col("prod_category_nm"))))

quality_report(df, "silver.products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravar

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])
df = df.withColumn("silver_processed_at", F.current_timestamp())

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.products")
)

print(f"silver.products gravado: {df.count():,} linhas")

# Tabela auxiliar de tradução também na silver
df_cat_clean = df_cat.drop(*[c for c in audit_cols if c in df_cat.columns])
df_cat_clean = df_cat_clean.withColumn("silver_processed_at", F.current_timestamp())

(
    df_cat_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.category_translation")
)

print(f"silver.category_translation gravado: {df_cat_clean.count():,} linhas")

# COMMAND ----------

register_table_metadata(spark, CATALOG, "silver.products")
register_table_metadata(spark, CATALOG, "silver.category_translation")

spark.sql("""
    SELECT prod_category_en_nm, COUNT(*) AS qty
    FROM silver.products
    GROUP BY 1 ORDER BY 2 DESC LIMIT 10
""").show()
