# Databricks notebook source
# MAGIC %md
# MAGIC # ⚙️ Config — Paths e Constantes Compartilhadas
# MAGIC
# MAGIC Este notebook é incluído via `%run ./_config` nos demais notebooks.
# MAGIC Centraliza todos os paths e constantes do pipeline Medallion.

# COMMAND ----------

# MAGIC %md ## Paths base
# MAGIC
# MAGIC Storage: External Location S3 configurada no Databricks Unity Catalog.
# MAGIC
# MAGIC Ajuste `BASE_PATH` conforme necessário:
# MAGIC - **S3 (atual):** `s3://apoena-stack-lakehouse-prd`
# MAGIC - **Unity Catalog Volume:** `/Volumes/<catalog>/<schema>/<volume>`
# MAGIC - **DBFS (fallback local):** `dbfs:/olist`
# MAGIC
# MAGIC > ⚠️ O cluster precisa ter permissão de leitura/escrita na External Location
# MAGIC > configurada no Unity Catalog (`CREATE EXTERNAL LOCATION` ou via admin).

# COMMAND ----------

BASE_PATH = "s3://apoena-stack-lakehouse-prd"

RAW_PATH    = f"{BASE_PATH}/raw"
BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH   = f"{BASE_PATH}/gold"

# COMMAND ----------

# MAGIC %md ## Mapeamento CSV → nome lógico

# COMMAND ----------

# Mapeamento: nome lógico → arquivo CSV esperado em RAW_PATH
OLIST_SOURCES = {
    "customers":                  "olist_customers_dataset.csv",
    "orders":                     "olist_orders_dataset.csv",
    "order_items":                "olist_order_items_dataset.csv",
    "order_payments":             "olist_order_payments_dataset.csv",
    "order_reviews":              "olist_order_reviews_dataset.csv",
    "products":                   "olist_products_dataset.csv",
    "sellers":                    "olist_sellers_dataset.csv",
    "product_category_translation": "product_category_name_translation.csv",
    "geolocation":                "olist_geolocation_dataset.csv",
}

# COMMAND ----------

print("✅ Config carregado")
print(f"   RAW    → {RAW_PATH}")
print(f"   BRONZE → {BRONZE_PATH}")
print(f"   SILVER → {SILVER_PATH}")
print(f"   GOLD   → {GOLD_PATH}")
