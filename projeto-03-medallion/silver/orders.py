# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — orders
# MAGIC
# MAGIC **Transformações:**
# MAGIC - Tipagem de todos os campos timestamp
# MAGIC - Normaliza `order_status` (lower + trim)
# MAGIC - Calcula `days_to_deliver` e `delivery_delay_days`
# MAGIC - Remove duplicatas por `order_id` e registros sem chave

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F

TABLE = "orders"
bronze_path = f"{BRONZE_PATH}/{TABLE}"
silver_path = f"{SILVER_PATH}/{TABLE}"

df = spark.read.format("delta").load(bronze_path)
print(f"Bronze: {df.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## Transformações

# COMMAND ----------

TIMESTAMP_COLS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

df_silver = df
for col in TIMESTAMP_COLS:
    df_silver = df_silver.withColumn(col, F.to_timestamp(F.col(col)))

df_silver = (
    df_silver
    .withColumn("order_status", F.trim(F.lower(F.col("order_status"))))
    .withColumn(
        "days_to_deliver",
        F.when(
            F.col("order_delivered_customer_date").isNotNull(),
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_purchase_timestamp"),
            ),
        )
    )
    .withColumn(
        "delivery_delay_days",
        F.when(
            F.col("order_delivered_customer_date").isNotNull(),
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_estimated_delivery_date"),
            ),
        )
    )
    .dropDuplicates(["order_id"])
    .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
)

# COMMAND ----------

# MAGIC %md ## Distribuição de status

# COMMAND ----------

display(df_silver.groupBy("order_status").count().orderBy(F.desc("count")))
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
