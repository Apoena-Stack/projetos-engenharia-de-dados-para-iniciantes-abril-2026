# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — order_reviews
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Tipagem de timestamps de criação e resposta
# MAGIC - `review_score` como inteiro
# MAGIC - Mantém apenas a avaliação mais recente por `order_id` (window function)
# MAGIC - Filtra registros sem `order_id` ou sem `review_score`

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

TABLE = "order_reviews"

df = spark.read.table(f"{BRONZE_CATALOG}.{OLIST_SCHEMA}.{TABLE}")
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

df_typed = (
    df
    .withColumn("review_creation_date",    F.to_timestamp(F.col("review_creation_date")))
    .withColumn("review_answer_timestamp", F.to_timestamp(F.col("review_answer_timestamp")))
    .withColumn("review_score",            F.col("review_score").cast("int"))
    .filter(F.col("order_id").isNotNull() & F.col("review_score").isNotNull())
)

# Mantém avaliação mais recente por pedido
window = Window.partitionBy("order_id").orderBy(F.desc("review_creation_date"))
df_silver = (
    df_typed
    .withColumn("_rank", F.row_number().over(window))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

# COMMAND ----------

# MAGIC %md ## Distribuição de notas

# COMMAND ----------

display(df_silver.groupBy("review_score").count().orderBy("review_score"))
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
