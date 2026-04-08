# Databricks notebook source
# MAGIC %md
# MAGIC # 10 — Gold: Delivery Satisfaction Metrics
# MAGIC
# MAGIC **Hipótese:** *Delivery performance is key driver of satisfaction variation*
# MAGIC
# MAGIC Tabela `gold.delivery_satisfaction_metrics` — granularidade 1 linha por pedido entregue.
# MAGIC
# MAGIC ### Colunas geradas
# MAGIC | Coluna | Descrição |
# MAGIC |---|---|
# MAGIC | `ord_id` | Chave do pedido |
# MAGIC | `cust_state_cd` | UF do cliente |
# MAGIC | `seller_state_cd` | UF do vendedor (item principal) |
# MAGIC | `prod_category_en_nm` | Categoria do produto em inglês |
# MAGIC | `pay_type_cd` | Tipo de pagamento principal |
# MAGIC | `ord_purchase_at` | Timestamp da compra |
# MAGIC | `ord_estimated_delivery_at` | Data estimada de entrega |
# MAGIC | `ord_delivered_at` | Data real de entrega |
# MAGIC | `delivery_days_actual` | Dias entre compra e entrega real |
# MAGIC | `delivery_days_estimated` | Dias entre compra e prazo estimado |
# MAGIC | `delivery_delay_days` | Atraso (+) ou adiantamento (-) em dias |
# MAGIC | `delivery_delay_flag` | 1 se atrasou |
# MAGIC | `delivery_ontime_flag` | 1 se entregue no prazo ou antes |
# MAGIC | `rev_score` | Nota 1–5 |
# MAGIC | `rev_score_bucket` | detractor / neutral / promoter |
# MAGIC | `total_items_qty` | Qtd de itens no pedido |
# MAGIC | `ord_total_amt` | Valor total dos itens (BRL) |
# MAGIC | `ord_total_freight_amt` | Valor total do frete (BRL) |

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Shared/olist/utils")

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.catalog import register_table_metadata

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leitura das Silver

# COMMAND ----------

orders    = spark.table("silver.orders")
customers = spark.table("silver.customers")
reviews   = spark.table("silver.order_reviews")
items     = spark.table("silver.order_items")
sellers   = spark.table("silver.sellers")
products  = spark.table("silver.products")
payments  = spark.table("silver.order_payments")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtro base: apenas pedidos entregues com avaliação

# COMMAND ----------

# Somente pedidos com entrega confirmada
orders_delivered = orders.filter(
    (F.col("ord_status_cd") == "delivered") &
    F.col("ord_delivered_at").isNotNull() &
    F.col("ord_estimated_delivery_at").isNotNull()
)

print(f"Pedidos entregues: {orders_delivered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Métricas de entrega

# COMMAND ----------

orders_delivery = orders_delivered.select(
    "ord_id",
    "cust_id",
    "ord_purchase_at",
    "ord_estimated_delivery_at",
    "ord_delivered_at",
    # Dias reais de entrega (compra → entrega real)
    F.datediff(
        F.col("ord_delivered_at"),
        F.col("ord_purchase_at")
    ).alias("delivery_days_actual"),
    # Dias estimados (compra → prazo estimado)
    F.datediff(
        F.col("ord_estimated_delivery_at"),
        F.col("ord_purchase_at")
    ).alias("delivery_days_estimated"),
    # Atraso: positivo = atrasou, negativo = adiantou
    F.datediff(
        F.col("ord_delivered_at"),
        F.col("ord_estimated_delivery_at")
    ).alias("delivery_delay_days"),
)

orders_delivery = (
    orders_delivery
    .withColumn(
        "delivery_delay_flag",
        F.when(F.col("delivery_delay_days") > 0, 1).otherwise(0)
    )
    .withColumn(
        "delivery_ontime_flag",
        F.when(F.col("delivery_delay_days") <= 0, 1).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Review score + bucket

# COMMAND ----------

reviews_clean = reviews.select("ord_id", "rev_score").withColumn(
    "rev_score_bucket",
    F.when(F.col("rev_score") <= 2, "detractor")
     .when(F.col("rev_score") == 3, "neutral")
     .otherwise("promoter")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agregados de itens por pedido
# MAGIC Usa o item_seq_id=1 para pegar vendedor e produto principal do pedido.

# COMMAND ----------

# Vendedor e produto do item principal (seq=1)
main_item = (
    items
    .filter(F.col("item_seq_id") == 1)
    .select("ord_id", "seller_id", "prod_id")
)

# Totais do pedido (todos os itens)
order_totals = (
    items
    .groupBy("ord_id")
    .agg(
        F.count("item_seq_id").alias("total_items_qty"),
        F.round(F.sum("item_price_amt"), 2).alias("ord_total_amt"),
        F.round(F.sum("item_freight_amt"), 2).alias("ord_total_freight_amt"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pagamento principal por pedido (seq=1)

# COMMAND ----------

main_payment = (
    payments
    .filter(F.col("pay_seq_id") == 1)
    .select("ord_id", "pay_type_cd")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Joins — montando a tabela Gold

# COMMAND ----------

gold = (
    orders_delivery
    # Cliente
    .join(customers.select("cust_id", "cust_state_cd"), on="cust_id", how="left")
    # Review
    .join(reviews_clean, on="ord_id", how="left")
    # Item principal
    .join(main_item, on="ord_id", how="left")
    # Totais de itens
    .join(order_totals, on="ord_id", how="left")
    # Vendedor
    .join(sellers.select("seller_id", "seller_state_cd"), on="seller_id", how="left")
    # Produto (categoria)
    .join(
        products.select("prod_id", "prod_category_en_nm"),
        on="prod_id", how="left"
    )
    # Pagamento principal
    .join(main_payment, on="ord_id", how="left")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Seleção e ordenação final das colunas

# COMMAND ----------

gold_final = gold.select(
    "ord_id",
    "cust_state_cd",
    "seller_state_cd",
    "prod_category_en_nm",
    "pay_type_cd",
    "ord_purchase_at",
    "ord_estimated_delivery_at",
    "ord_delivered_at",
    "delivery_days_actual",
    "delivery_days_estimated",
    "delivery_delay_days",
    "delivery_delay_flag",
    "delivery_ontime_flag",
    "rev_score",
    "rev_score_bucket",
    "total_items_qty",
    "ord_total_amt",
    "ord_total_freight_amt",
)

print(f"Gold rows: {gold_final.count():,}")
gold_final.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravar Gold

# COMMAND ----------

(
    gold_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold.delivery_satisfaction_metrics")
)

print("gold.delivery_satisfaction_metrics gravado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Registrar Metadados Unity Catalog

# COMMAND ----------

register_table_metadata(spark, CATALOG, "gold.delivery_satisfaction_metrics")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Análises Exploratórias — Validação da Hipótese
# MAGIC
# MAGIC ### H0: Delivery performance is key driver of satisfaction variation

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Média de review score: delayed vs on-time

# COMMAND ----------

spark.sql("""
    SELECT
        delivery_delay_flag,
        CASE WHEN delivery_delay_flag = 1 THEN 'Delayed' ELSE 'On-Time' END AS delivery_group,
        COUNT(*)                             AS total_orders,
        ROUND(AVG(rev_score), 3)             AS avg_review_score,
        ROUND(STDDEV(rev_score), 3)          AS stddev_score,
        SUM(CASE WHEN rev_score_bucket = 'promoter'  THEN 1 ELSE 0 END) AS promoters,
        SUM(CASE WHEN rev_score_bucket = 'neutral'   THEN 1 ELSE 0 END) AS neutrals,
        SUM(CASE WHEN rev_score_bucket = 'detractor' THEN 1 ELSE 0 END) AS detractors
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
    GROUP BY 1, 2
    ORDER BY 1
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Score médio por bucket de atraso (grouping por faixa de dias)

# COMMAND ----------

spark.sql("""
    SELECT
        CASE
            WHEN delivery_delay_days <= -7  THEN '> 7 dias adiantado'
            WHEN delivery_delay_days <= 0   THEN '0-7 dias adiantado'
            WHEN delivery_delay_days <= 3   THEN '1-3 dias atraso'
            WHEN delivery_delay_days <= 7   THEN '4-7 dias atraso'
            WHEN delivery_delay_days <= 14  THEN '8-14 dias atraso'
            ELSE '> 14 dias atraso'
        END AS delay_bucket,
        COUNT(*)                   AS total_orders,
        ROUND(AVG(rev_score), 3)   AS avg_score,
        ROUND(
            SUM(CASE WHEN rev_score_bucket = 'promoter' THEN 1.0 ELSE 0 END)
            / COUNT(*) * 100, 1
        )                          AS promoter_rate_pct
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
      AND delivery_delay_days IS NOT NULL
    GROUP BY 1
    ORDER BY MIN(delivery_delay_days)
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. On-time rate e score médio por UF do cliente (Top 10)

# COMMAND ----------

spark.sql("""
    SELECT
        cust_state_cd,
        COUNT(*)                                              AS total_orders,
        ROUND(AVG(delivery_ontime_flag) * 100, 1)            AS ontime_rate_pct,
        ROUND(AVG(rev_score), 3)                             AS avg_score,
        ROUND(AVG(delivery_days_actual), 1)                  AS avg_delivery_days
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
    GROUP BY 1
    HAVING COUNT(*) >= 100
    ORDER BY ontime_rate_pct DESC
    LIMIT 10
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Score médio por categoria de produto (Top 15)

# COMMAND ----------

spark.sql("""
    SELECT
        COALESCE(prod_category_en_nm, 'unknown')              AS category,
        COUNT(*)                                               AS total_orders,
        ROUND(AVG(delivery_delay_days), 1)                    AS avg_delay_days,
        ROUND(AVG(delivery_ontime_flag) * 100, 1)             AS ontime_rate_pct,
        ROUND(AVG(rev_score), 3)                              AS avg_score
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
    GROUP BY 1
    HAVING COUNT(*) >= 50
    ORDER BY avg_score ASC
    LIMIT 15
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Correlação de Pearson: delivery_delay_days × rev_score

# COMMAND ----------

spark.sql("""
    SELECT
        ROUND(CORR(delivery_delay_days, rev_score), 4) AS pearson_delay_vs_score,
        ROUND(CORR(delivery_days_actual, rev_score), 4) AS pearson_actual_days_vs_score,
        ROUND(CORR(delivery_ontime_flag, rev_score), 4) AS pearson_ontime_vs_score
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
      AND delivery_delay_days IS NOT NULL
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Distribuição de score_bucket por grupo de entrega

# COMMAND ----------

spark.sql("""
    SELECT
        rev_score_bucket,
        ROUND(AVG(delivery_delay_days), 2) AS avg_delay_days,
        ROUND(AVG(delivery_days_actual), 2) AS avg_actual_days,
        COUNT(*)                            AS total,
        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 1) AS pct_of_total
    FROM gold.delivery_satisfaction_metrics
    WHERE rev_score IS NOT NULL
    GROUP BY 1
    ORDER BY avg_delay_days DESC
""").show()
