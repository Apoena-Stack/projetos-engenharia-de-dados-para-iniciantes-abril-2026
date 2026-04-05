# Databricks notebook source
# MAGIC %md
# MAGIC # 09 — Silver: Order Items + Geolocation
# MAGIC Dois notebooks consolidados: itens de pedido e geolocalização (por CEP agregado).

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
# MAGIC ## Order Items

# COMMAND ----------

df_items = apply_taxonomy(spark.table("bronze.olist_order_items"), "order_items")

df_items = deduplicate(df_items, subset=["ord_id", "item_seq_id"])
df_items = assert_no_nulls(df_items, ["ord_id", "prod_id", "seller_id"], raise_on_fail=False)
df_items = assert_range(df_items, "item_price_amt", 0, 99_999, raise_on_fail=False)
df_items = assert_range(df_items, "item_freight_amt", 0, 9_999, raise_on_fail=False)

quality_report(df_items, "silver.order_items")

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df_items = df_items.drop(*[c for c in audit_cols if c in df_items.columns])
df_items = df_items.withColumn("silver_processed_at", F.current_timestamp())

(
    df_items.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.order_items")
)

print(f"silver.order_items gravado: {df_items.count():,} linhas")
register_table_metadata(spark, CATALOG, "silver.order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Geolocation
# MAGIC
# MAGIC Como há múltiplos registros por CEP (coordenadas ligeiramente diferentes),
# MAGIC agregamos para 1 linha por CEP usando a mediana de lat/lng.

# COMMAND ----------

df_geo = apply_taxonomy(spark.table("bronze.olist_geolocation"), "geolocation")

# Agregar para 1 linha por CEP (mediana lat/lng para robustez)
df_geo_agg = (
    df_geo
    .groupBy("geo_zip_cd", "geo_state_cd")
    .agg(
        F.percentile_approx("geo_lat", 0.5).alias("geo_lat"),
        F.percentile_approx("geo_lng", 0.5).alias("geo_lng"),
        F.first("geo_city_nm").alias("geo_city_nm"),
    )
)

df_geo_agg = df_geo_agg.withColumn("silver_processed_at", F.current_timestamp())

(
    df_geo_agg.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.geolocation")
)

print(f"silver.geolocation gravado: {df_geo_agg.count():,} linhas (CEPs únicos)")
register_table_metadata(spark, CATALOG, "silver.geolocation")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validações finais

# COMMAND ----------

spark.sql("""
    SELECT COUNT(*) AS total_items,
           ROUND(AVG(item_price_amt), 2) AS avg_price,
           ROUND(AVG(item_freight_amt), 2) AS avg_freight
    FROM silver.order_items
""").show()

spark.sql("SELECT COUNT(*) AS total_zips FROM silver.geolocation").show()
