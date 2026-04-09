# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 Gold — customer_360
# MAGIC
# MAGIC **Objetivo:** Consolidar uma linha por `customer_unique_id` com todas as métricas
# MAGIC necessárias para responder: *"Quais as características dos clientes que mais compram?"*
# MAGIC
# MAGIC ## Colunas produzidas
# MAGIC
# MAGIC | Grupo | Colunas |
# MAGIC |-------|---------|
# MAGIC | Identificação | `customer_unique_id`, `customer_state`, `customer_city` |
# MAGIC | Volume | `total_orders`, `total_items`, `total_revenue`, `total_paid`, `avg_order_value` |
# MAGIC | Recência | `first_purchase_date`, `last_purchase_date`, `days_since_last_order` |
# MAGIC | Experiência | `avg_review_score`, `avg_days_to_deliver`, `pct_late_orders` |
# MAGIC | Comportamento | `top_category`, `distinct_categories`, `preferred_payment`, `avg_installments` |
# MAGIC | RFM | `rfm_recency_score`, `rfm_frequency_score`, `rfm_monetary_score`, `rfm_segment` |

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType

# COMMAND ----------

# MAGIC %md ## 1. Leitura das tabelas Silver

# COMMAND ----------

customers = spark.read.format("delta").load(f"{SILVER_PATH}/customers")
orders    = spark.read.format("delta").load(f"{SILVER_PATH}/orders")
items     = spark.read.format("delta").load(f"{SILVER_PATH}/order_items")
products  = spark.read.format("delta").load(f"{SILVER_PATH}/products").select("product_id", "category_name_en")
payments  = spark.read.format("delta").load(f"{SILVER_PATH}/order_payments")
reviews   = spark.read.format("delta").load(f"{SILVER_PATH}/order_reviews")

print("Tabelas Silver carregadas ✅")

# COMMAND ----------

# MAGIC %md ## 2. Base de pedidos
# MAGIC
# MAGIC Considera apenas pedidos em status final relevante para análise de comportamento de compra.

# COMMAND ----------

VALID_STATUSES = ["delivered", "shipped", "invoiced", "processing"]

order_base = (
    orders
    .filter(F.col("order_status").isin(VALID_STATUSES))
    .join(customers, on="customer_id", how="inner")
    .join(items,     on="order_id",    how="inner")
    .join(products,  on="product_id",  how="left")
)

print(f"order_base: {order_base.count():,} linhas")

# COMMAND ----------

# MAGIC %md ## 3. Data de referência para recência
# MAGIC
# MAGIC Usamos a data máxima do dataset como "hoje" para garantir reprodutibilidade.

# COMMAND ----------

max_date = order_base.agg(F.max("order_purchase_timestamp")).collect()[0][0]
print(f"Data de referência (max do dataset): {max_date}")

# COMMAND ----------

# MAGIC %md ## 4. Forma de pagamento dominante por pedido

# COMMAND ----------

window_pay = Window.partitionBy("order_id").orderBy(F.desc("payment_value"))

payment_agg = (
    payments
    .withColumn("_rank", F.row_number().over(window_pay))
    .filter(F.col("_rank") == 1)
    .groupBy("order_id")
    .agg(
        F.first("payment_type").alias("payment_type"),
        F.avg("payment_installments").alias("avg_installments"),
    )
)

# COMMAND ----------

# MAGIC %md ## 5. Métricas principais por customer_unique_id

# COMMAND ----------

metrics = (
    order_base
    .join(payment_agg, on="order_id", how="left")
    .groupBy("customer_unique_id", "customer_state", "customer_city", "zip_code_prefix")
    .agg(
        # --- Volume ---
        F.countDistinct("order_id").alias("total_orders"),
        F.count("order_item_id").alias("total_items"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.sum("freight_value"), 2).alias("total_freight"),
        F.round(F.sum("item_total_value"), 2).alias("total_paid"),
        F.round(F.sum("item_total_value") / F.countDistinct("order_id"), 2).alias("avg_order_value"),
        F.round(F.count("order_item_id") / F.countDistinct("order_id"), 2).alias("avg_items_per_order"),

        # --- Tempo / Recência ---
        F.min("order_purchase_timestamp").cast("date").alias("first_purchase_date"),
        F.max("order_purchase_timestamp").cast("date").alias("last_purchase_date"),
        F.datediff(F.lit(max_date), F.max("order_purchase_timestamp")).alias("days_since_last_order"),
        F.datediff(
            F.max("order_purchase_timestamp").cast("date"),
            F.min("order_purchase_timestamp").cast("date"),
        ).alias("customer_lifetime_days"),

        # --- Experiência de entrega ---
        F.round(F.avg("days_to_deliver"), 1).alias("avg_days_to_deliver"),
        F.round(F.avg("delivery_delay_days"), 1).alias("avg_delivery_delay"),
        F.round(
            F.sum(F.when(F.col("delivery_delay_days") > 0, 1).otherwise(0))
            / F.countDistinct("order_id"),
            3,
        ).alias("pct_late_orders"),

        # --- Comportamento ---
        F.countDistinct("category_name_en").alias("distinct_categories"),
        F.first("payment_type").alias("preferred_payment"),
        F.round(F.avg("avg_installments"), 1).alias("avg_installments"),
    )
)

# COMMAND ----------

# MAGIC %md ## 6. Categoria mais comprada (top_category)

# COMMAND ----------

category_counts = (
    order_base
    .filter(F.col("category_name_en").isNotNull())
    .groupBy("customer_unique_id", "category_name_en")
    .agg(F.count("order_item_id").alias("cat_count"))
)

window_cat = Window.partitionBy("customer_unique_id").orderBy(F.desc("cat_count"))

top_category = (
    category_counts
    .withColumn("_rank", F.row_number().over(window_cat))
    .filter(F.col("_rank") == 1)
    .select("customer_unique_id", F.col("category_name_en").alias("top_category"))
)

# COMMAND ----------

# MAGIC %md ## 7. Nota média de reviews por cliente

# COMMAND ----------

review_agg = (
    reviews
    .join(orders.select("order_id", "customer_id"), on="order_id", how="inner")
    .join(customers.select("customer_id", "customer_unique_id"), on="customer_id", how="inner")
    .groupBy("customer_unique_id")
    .agg(F.round(F.avg("review_score"), 2).alias("avg_review_score"))
)

# COMMAND ----------

# MAGIC %md ## 8. Junta tudo

# COMMAND ----------

customer_360 = (
    metrics
    .join(top_category, on="customer_unique_id", how="left")
    .join(review_agg,   on="customer_unique_id", how="left")
)

# COMMAND ----------

# MAGIC %md ## 9. Scoring RFM (ntile 1-4)
# MAGIC
# MAGIC - **Recência:** dias desde último pedido → menor = melhor → score 4 = mais recente
# MAGIC - **Frequência:** total_orders → maior = melhor → score 4 = mais frequente
# MAGIC - **Monetário:** total_paid → maior = melhor → score 4 = maior gasto

# COMMAND ----------

# Recência: ascendente (menor dias = score mais alto)
w_r = Window.orderBy(F.col("days_since_last_order").asc())
# Frequência: descendente (mais pedidos = score mais alto)
w_f = Window.orderBy(F.col("total_orders").desc())
# Monetário: descendente (maior gasto = score mais alto)
w_m = Window.orderBy(F.col("total_paid").desc())

customer_360 = (
    customer_360
    .withColumn("rfm_recency_score",   F.ntile(4).over(w_r))
    .withColumn("rfm_frequency_score", F.ntile(4).over(w_f))
    .withColumn("rfm_monetary_score",  F.ntile(4).over(w_m))
)

# COMMAND ----------

# MAGIC %md ## 10. Segmentação RFM

# COMMAND ----------

avg_rfm = (
    F.col("rfm_recency_score")
    + F.col("rfm_frequency_score")
    + F.col("rfm_monetary_score")
) / 3.0

customer_360 = customer_360.withColumn(
    "rfm_segment",
    F.when(avg_rfm >= 3.5,                                                   F.lit("Champions"))
     .when((avg_rfm >= 2.5) & (F.col("rfm_recency_score") >= 3),             F.lit("Loyal"))
     .when((avg_rfm >= 2.5) & (F.col("rfm_recency_score") < 3),              F.lit("At Risk"))
     .when((avg_rfm >= 1.5) & (F.col("rfm_recency_score") >= 3),             F.lit("Promising"))
     .otherwise(F.lit("Lost")),
)

# COMMAND ----------

# MAGIC %md ## 11. Preview

# COMMAND ----------

display(customer_360.orderBy(F.desc("total_paid")).limit(20))
print(f"\nTotal de clientes únicos: {customer_360.count():,}")
print("\nDistribuição por segmento RFM:")
display(customer_360.groupBy("rfm_segment").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md ## 12. Persistência

# COMMAND ----------

gold_path = f"{GOLD_PATH}/customer_360"

(
    customer_360.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_path)
)

print(f"✅ Gold 'customer_360' salvo em {gold_path}")
