# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — order_payments
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Tipagem de `payment_value` como Decimal(12,2)
# MAGIC - Remove registros sem `order_id`
# MAGIC - Deduplica por `(order_id, payment_sequential, payment_type)`

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

TABLE = "order_payments"

df = spark.read.table(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.{TABLE}")
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_silver = (
    df
    .withColumn("payment_value", F.col("payment_value").cast(DecimalType(12, 2)))
    .filter(F.col("order_id").isNotNull())
    .dropDuplicates(["order_id", "payment_sequential", "payment_type"])
)

# COMMAND ----------

# MAGIC %md ## Distribuição de formas de pagamento

# COMMAND ----------

display(df_silver.groupBy("payment_type").count().orderBy(F.desc("count")))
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
