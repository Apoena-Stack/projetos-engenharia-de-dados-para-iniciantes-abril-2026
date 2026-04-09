# Databricks notebook source
# MAGIC %md
# MAGIC # ⚙️ Config — Paths e Constantes Compartilhadas
# MAGIC
# MAGIC Este notebook é incluído via `%run ./_config` nos demais notebooks.
# MAGIC Centraliza todos os paths e constantes do pipeline Medallion.

# COMMAND ----------

# MAGIC %md ## Paths base
# MAGIC
# MAGIC Ajuste `BASE_PATH` conforme seu ambiente:
# MAGIC - **DBFS (padrão):** `dbfs:/olist`
# MAGIC - **Unity Catalog Volume:** `/Volumes/<catalog>/<schema>/<volume>/olist`

# COMMAND ----------

BASE_PATH = "dbfs:/olist"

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
