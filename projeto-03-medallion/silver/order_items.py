# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — order_items
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Tipagem de `price` e `freight_value` como Decimal(12,2)
# MAGIC - Tipagem de `shipping_limit_date` como timestamp
# MAGIC - Cria `item_total_value` = price + freight_value
# MAGIC - Filtra itens com preço zero ou nulo

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

TABLE = "order_items"
bronze_path = f"{BRONZE_PATH}/{TABLE}"
silver_path = f"{SILVER_PATH}/{TABLE}"

df = spark.read.format("delta").load(bronze_path)
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_silver = (
    df
    .withColumn("price",              F.col("price").cast(DecimalType(12, 2)))
    .withColumn("freight_value",      F.col("freight_value").cast(DecimalType(12, 2)))
    .withColumn("shipping_limit_date", F.to_timestamp(F.col("shipping_limit_date")))
    .withColumn(
        "item_total_value",
        (F.col("price") + F.col("freight_value")).cast(DecimalType(12, 2))
    )
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("price") > 0)
)

# COMMAND ----------

# MAGIC %md ## Validação rápida

# COMMAND ----------

display(df_silver.describe(["price", "freight_value", "item_total_value"]))
print(f"Silver: {df_silver.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Persistência

# COMMAND ----------

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_path)
)

print(f"✅ Silver '{TABLE}' salvo em {silver_path}")
