# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup
# MAGIC Cria o catalog `olist`, os databases `raw`, `bronze`, `silver`, `gold`
# MAGIC e garante que o diretório de dados existe no DBFS/volume.
# MAGIC
# MAGIC **Execute este notebook uma única vez antes de rodar o pipeline.**

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parâmetros globais

# COMMAND ----------

# Altere aqui para apontar para o seu catalog no Unity Catalog
CATALOG = "olist"

# Caminho base onde os CSVs serão lidos (DBFS ou Volume)
# Em Unity Catalog com Volumes: /Volumes/olist/raw/landing/
# Em modo local/DBFS legacy:   dbfs:/FileStore/olist/data/
DATA_PATH = "/Volumes/olist/raw/landing"

LAYERS = ["raw", "bronze", "silver", "gold"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criar Catalog

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
print(f"Catalog '{CATALOG}' pronto.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criar Schemas (camadas Medallion)

# COMMAND ----------

for layer in LAYERS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{layer}")
    print(f"  Schema '{layer}' criado/confirmado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criar Volume para dados brutos (Unity Catalog)

# COMMAND ----------

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.raw.landing
    COMMENT 'Volume de landing zone para os CSVs da Olist'
""")
print("Volume 'landing' criado/confirmado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar estrutura

# COMMAND ----------

print("=== Catalog criado ===")
spark.sql(f"SHOW SCHEMAS IN {CATALOG}").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Instruções para upload dos CSVs
# MAGIC
# MAGIC Faça download do dataset em:
# MAGIC https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
# MAGIC
# MAGIC Arquivos esperados em `{DATA_PATH}`:
# MAGIC ```
# MAGIC olist_orders_dataset.csv
# MAGIC olist_order_items_dataset.csv
# MAGIC olist_order_payments_dataset.csv
# MAGIC olist_order_reviews_dataset.csv
# MAGIC olist_customers_dataset.csv
# MAGIC olist_sellers_dataset.csv
# MAGIC olist_products_dataset.csv
# MAGIC olist_product_category_name_translation.csv
# MAGIC olist_geolocation_dataset.csv
# MAGIC ```
# MAGIC
# MAGIC Upload via UI: **Catalog > olist > raw > landing > Upload**
