# Databricks notebook source
# MAGIC %md
# MAGIC # 07 — Silver: Order Reviews
# MAGIC Taxonomia, validação de score (1-5), deduplicação por rev_id.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Shared/olist/utils")

from pyspark.sql import functions as F
from utils.taxonomy import apply_taxonomy
from utils.quality import deduplicate, assert_no_nulls, assert_range, quality_report
from utils.catalog import register_table_metadata

CATALOG = "olist"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

df = spark.table("bronze.olist_order_reviews")
print(f"Bronze rows: {df.count():,}")

df = apply_taxonomy(df, "order_reviews")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualidade

# COMMAND ----------

# Deduplicar: manter última resposta por pedido (maior rev_answered_at)
df = (
    df
    .withColumn(
        "_row_num",
        F.row_number().over(
            __import__("pyspark.sql.window", fromlist=["Window"])
            .Window.partitionBy("ord_id")
            .orderBy(F.col("rev_answered_at").desc_nulls_last())
        )
    )
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
)

df = assert_no_nulls(df, ["rev_id", "ord_id", "rev_score"], raise_on_fail=False)

# Score deve ser entre 1 e 5
df = assert_range(df, "rev_score", 1, 5, raise_on_fail=False)

# Filtrar scores inválidos ao invés de falhar
df = df.filter(F.col("rev_score").between(1, 5))

quality_report(df, "silver.order_reviews")

# COMMAND ----------

audit_cols = ["_ingested_at", "_source_file", "_ingested_dt", "bronze_loaded_at"]
df = df.drop(*[c for c in audit_cols if c in df.columns])
df = df.withColumn("silver_processed_at", F.current_timestamp())

(
    df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.order_reviews")
)

print(f"silver.order_reviews gravado: {df.count():,} linhas")

# COMMAND ----------

register_table_metadata(spark, CATALOG, "silver.order_reviews")

spark.sql("""
    SELECT rev_score, COUNT(*) AS qty, ROUND(COUNT(*)*100.0/SUM(COUNT(*)) OVER(), 1) AS pct
    FROM silver.order_reviews
    GROUP BY 1 ORDER BY 1
""").show()
