# Databricks notebook source
# MAGIC %md
# MAGIC # 📊 Análise — Características dos Clientes que Mais Compram
# MAGIC
# MAGIC Lê a tabela Gold `customer_360` e responde as perguntas de negócio.

# COMMAND ----------

# MAGIC %run ../_config

# COMMAND ----------

from pyspark.sql import functions as F

gold_path = f"{GOLD_PATH}/customer_360"
df = spark.read.format("delta").load(gold_path)

print(f"Total de clientes únicos: {df.count():,}")

# COMMAND ----------

# MAGIC %md ## 1. Distribuição por Segmento RFM
# MAGIC
# MAGIC Quão grande é cada segmento e qual sua receita total?

# COMMAND ----------

display(
    df.groupBy("rfm_segment")
    .agg(
        F.count("*").alias("total_clientes"),
        F.round(F.sum("total_paid"), 2).alias("receita_total"),
        F.round(F.avg("total_paid"), 2).alias("ticket_medio"),
        F.round(F.avg("total_orders"), 2).alias("pedidos_medio"),
    )
    .orderBy(F.desc("receita_total"))
)

# COMMAND ----------

# MAGIC %md ## 2. Perfil comparativo: Champions vs Lost
# MAGIC
# MAGIC Quais métricas mais diferenciam os melhores dos piores clientes?

# COMMAND ----------

display(
    df.filter(F.col("rfm_segment").isin("Champions", "Lost"))
    .groupBy("rfm_segment")
    .agg(
        F.round(F.avg("total_orders"), 2).alias("avg_pedidos"),
        F.round(F.avg("avg_order_value"), 2).alias("avg_ticket"),
        F.round(F.avg("avg_review_score"), 2).alias("avg_nota"),
        F.round(F.avg("avg_days_to_deliver"), 1).alias("avg_dias_entrega"),
        F.round(F.avg("pct_late_orders"), 3).alias("pct_atraso"),
        F.round(F.avg("distinct_categories"), 1).alias("avg_categorias"),
    )
)

# COMMAND ----------

# MAGIC %md ## 3. Top 10 estados com mais clientes Champions

# COMMAND ----------

display(
    df.filter(F.col("rfm_segment") == "Champions")
    .groupBy("customer_state")
    .count()
    .orderBy(F.desc("count"))
    .limit(10)
)

# COMMAND ----------

# MAGIC %md ## 4. Categorias preferidas dos Champions

# COMMAND ----------

display(
    df.filter(
        (F.col("rfm_segment") == "Champions") &
        F.col("top_category").isNotNull()
    )
    .groupBy("top_category")
    .count()
    .orderBy(F.desc("count"))
    .limit(10)
)

# COMMAND ----------

# MAGIC %md ## 5. Forma de pagamento por segmento

# COMMAND ----------

display(
    df.filter(F.col("preferred_payment").isNotNull())
    .groupBy("rfm_segment", "preferred_payment")
    .count()
    .orderBy("rfm_segment", F.desc("count"))
)

# COMMAND ----------

# MAGIC %md ## 6. Distribuição de ticket médio por segmento (histograma)
# MAGIC
# MAGIC Use o botão de visualização do Databricks para alterar para gráfico de barras/box plot.

# COMMAND ----------

display(
    df.select("rfm_segment", "avg_order_value")
    .filter(F.col("avg_order_value") < df.approxQuantile("avg_order_value", [0.99], 0.01)[0])
)

# COMMAND ----------

# MAGIC %md ## 7. Clientes com maior LTV (top 20)

# COMMAND ----------

display(
    df.select(
        "customer_unique_id",
        "customer_state",
        "rfm_segment",
        "total_orders",
        "total_paid",
        "avg_order_value",
        "avg_review_score",
        "top_category",
        "customer_lifetime_days",
    )
    .orderBy(F.desc("total_paid"))
    .limit(20)
)

# COMMAND ----------

# MAGIC %md ## 8. Clientes "At Risk" com alto potencial (Loyal que pode ser reativado)
# MAGIC
# MAGIC São clientes com bom histórico mas que não compram há muito tempo.

# COMMAND ----------

display(
    df.filter(
        (F.col("rfm_segment") == "At Risk") &
        (F.col("total_orders") >= 2) &
        (F.col("avg_review_score") >= 4)
    )
    .select(
        "customer_unique_id", "customer_state",
        "total_orders", "total_paid",
        "days_since_last_order", "avg_review_score",
        "top_category", "preferred_payment",
    )
    .orderBy(F.desc("total_paid"))
    .limit(30)
)
