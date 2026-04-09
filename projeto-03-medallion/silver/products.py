# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — products
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Join com `product_category_translation` para adicionar nome da categoria em inglês
# MAGIC - Tipagem de dimensões físicas e contagens como inteiro
# MAGIC - Renomeia colunas com typo do dataset original (lenght → length)

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F

TABLE = "products"

df_products    = spark.read.table(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.{TABLE}")
df_translation = spark.read.table(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.product_category_translation")

print(f"Bronze products: {df_products.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_silver = (
    df_products
    .join(
        df_translation.select("product_category_name", "product_category_name_english"),
        on="product_category_name",
        how="left",
    )
    .select(
        F.col("product_id"),
        F.col("product_category_name"),
        F.col("product_category_name_english").alias("category_name_en"),
        F.col("product_weight_g").cast("int"),
        F.col("product_length_cm").cast("int"),
        F.col("product_height_cm").cast("int"),
        F.col("product_width_cm").cast("int"),
        F.col("product_photos_qty").cast("int"),
        # dataset original tem typo "lenght"
        F.col("product_description_lenght").cast("int").alias("product_description_length"),
        F.col("product_name_lenght").cast("int").alias("product_name_length"),
    )
)

# COMMAND ----------

# MAGIC %md ## Top 10 categorias

# COMMAND ----------

display(
    df_silver.filter(F.col("category_name_en").isNotNull())
    .groupBy("category_name_en").count()
    .orderBy(F.desc("count")).limit(10)
)
print(f"Silver: {df_silver.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Persistência

# COMMAND ----------

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER_CATALOG}.{OLIST_SCHEMA}.{TABLE}")
)

count = spark.read.table(f"{SILVER_CATALOG}.{OLIST_SCHEMA}.{TABLE}").count()
print(f"✅ Silver '{TABLE}' salvo em {SILVER_CATALOG}.{OLIST_SCHEMA}.{TABLE} — {count:,} linhas")
