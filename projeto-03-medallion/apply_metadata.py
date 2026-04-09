# Databricks notebook source
# MAGIC %md
# MAGIC # 📋 Unity Catalog — Metadados Silver & Gold
# MAGIC
# MAGIC Aplica comentários de tabela e coluna via `ALTER TABLE` no Unity Catalog.
# MAGIC Deve ser executado **após** todos os notebooks Silver e Gold terem rodado ao menos uma vez.
# MAGIC
# MAGIC **Cobertura:**
# MAGIC - `SILVER_CATALOG.olist.*` — 7 tabelas
# MAGIC - `GOLD_CATALOG.olist.customer_360` — 1 tabela

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md ## Helper

# COMMAND ----------

def set_table_comment(catalog, schema, table, comment):
    spark.sql(f"""
        COMMENT ON TABLE {catalog}.{schema}.{table}
        IS '{comment}'
    """)

def set_column_comment(catalog, schema, table, column, comment):
    # Escapa aspas simples no comment para não quebrar o SQL
    comment_escaped = comment.replace("'", "\\'")
    spark.sql(f"""
        ALTER TABLE {catalog}.{schema}.{table}
        ALTER COLUMN {column}
        COMMENT '{comment_escaped}'
    """)

def apply_metadata(catalog, schema, table, table_comment, columns):
    """
    columns: lista de tuplas (nome_coluna, comentario)
    """
    print(f"\n→ {catalog}.{schema}.{table}")
    set_table_comment(catalog, schema, table, table_comment)
    for col_name, col_comment in columns:
        set_column_comment(catalog, schema, table, col_name, col_comment)
        print(f"   ✓ {col_name}")
    print(f"   ✅ Tabela concluída")

# COMMAND ----------

# MAGIC %md ## Silver — customers

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="customers",
    table_comment=(
        "Clientes únicos do e-commerce Olist. "
        "Camada Silver: deduplica por customer_id, normaliza cidade e estado. "
        "Fonte: olist_customers_dataset.csv."
    ),
    columns=[
        ("customer_id",         "Identificador do cliente por pedido (pode repetir para o mesmo comprador)."),
        ("customer_unique_id",  "Identificador único do comprador. Use esta chave para análises de comportamento."),
        ("customer_city",       "Cidade do cliente — normalizada para lowercase e sem espaços extras."),
        ("customer_state",      "UF do cliente — normalizada para uppercase (ex: SP, RJ)."),
        ("zip_code_prefix",     "Prefixo do CEP (5 dígitos)."),
        ("_ingestion_at",       "Timestamp UTC de quando o registro foi ingerido na camada Bronze."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — orders

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="orders",
    table_comment=(
        "Pedidos do e-commerce Olist. "
        "Camada Silver: tipagem de timestamps, normalização de status, "
        "cálculo de days_to_deliver e delivery_delay_days. "
        "Fonte: olist_orders_dataset.csv."
    ),
    columns=[
        ("order_id",                        "Identificador único do pedido."),
        ("customer_id",                     "Chave estrangeira para a tabela customers."),
        ("order_status",                    "Status do pedido — normalizado para lowercase (delivered, shipped, canceled, etc.)."),
        ("order_purchase_timestamp",        "Momento em que o pedido foi realizado pelo cliente."),
        ("order_approved_at",               "Momento em que o pagamento foi aprovado. Pode ser nulo."),
        ("order_delivered_carrier_date",    "Momento em que o pedido foi entregue à transportadora. Pode ser nulo."),
        ("order_delivered_customer_date",   "Momento em que o pedido foi entregue ao cliente. Nulo para pedidos não entregues."),
        ("order_estimated_delivery_date",   "Data estimada de entrega informada ao cliente no momento da compra."),
        ("days_to_deliver",                 "Dias corridos entre a compra e a entrega efetiva ao cliente. Nulo para pedidos não entregues."),
        ("delivery_delay_days",             "Diferença em dias entre entrega real e estimada. Positivo = atrasou, negativo = adiantou. Nulo para pedidos não entregues."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — order_items

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="order_items",
    table_comment=(
        "Itens de cada pedido do e-commerce Olist. "
        "Camada Silver: tipagem de price e freight_value para Decimal(12,2), "
        "criação de item_total_value, remoção de itens com preço zero. "
        "Fonte: olist_order_items_dataset.csv."
    ),
    columns=[
        ("order_id",            "Chave estrangeira para a tabela orders."),
        ("order_item_id",       "Número sequencial do item dentro do pedido (começa em 1)."),
        ("product_id",          "Chave estrangeira para a tabela products."),
        ("seller_id",           "Chave estrangeira para a tabela sellers."),
        ("shipping_limit_date", "Data limite para o vendedor enviar o pedido à transportadora."),
        ("price",               "Preço unitário do produto em R$ — Decimal(12,2). Itens com preço zero foram removidos."),
        ("freight_value",       "Valor do frete pago pelo cliente para este item em R$ — Decimal(12,2)."),
        ("item_total_value",    "Valor total do item (price + freight_value) em R$ — Decimal(12,2). Coluna derivada."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — order_payments

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="order_payments",
    table_comment=(
        "Pagamentos por pedido do e-commerce Olist. "
        "Um pedido pode ter múltiplas linhas (parcelamento ou meios combinados). "
        "Camada Silver: tipagem de payment_value, remoção de registros sem order_id, deduplicação. "
        "Fonte: olist_order_payments_dataset.csv."
    ),
    columns=[
        ("order_id",              "Chave estrangeira para a tabela orders."),
        ("payment_sequential",    "Sequência do pagamento quando há mais de um meio para o mesmo pedido."),
        ("payment_type",          "Meio de pagamento: credit_card, boleto, voucher, debit_card."),
        ("payment_installments",  "Número de parcelas escolhidas pelo cliente."),
        ("payment_value",         "Valor pago nesta linha de pagamento em R$ — Decimal(12,2)."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — order_reviews

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="order_reviews",
    table_comment=(
        "Avaliações de pedidos do e-commerce Olist. "
        "Camada Silver: tipagem de timestamps, filtragem de registros sem score, "
        "deduplicação mantendo a avaliação mais recente por order_id. "
        "Atenção: campos de texto livre (review_comment_title, review_comment_message) "
        "podem conter vírgulas e quebras de linha — tratados via multiLine na ingestão Bronze. "
        "Fonte: olist_order_reviews_dataset.csv."
    ),
    columns=[
        ("review_id",               "Identificador único da avaliação."),
        ("order_id",                "Chave estrangeira para a tabela orders."),
        ("review_score",            "Nota dada pelo cliente de 1 (pior) a 5 (melhor)."),
        ("review_comment_title",    "Título do comentário escrito pelo cliente. Pode ser nulo."),
        ("review_comment_message",  "Texto livre da avaliação escrita pelo cliente. Pode conter quebras de linha. Pode ser nulo."),
        ("review_creation_date",    "Momento em que a pesquisa de satisfação foi enviada ao cliente."),
        ("review_answer_timestamp", "Momento em que o cliente respondeu a pesquisa. Pode ser nulo."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — products

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="products",
    table_comment=(
        "Catálogo de produtos do e-commerce Olist. "
        "Camada Silver: join com product_category_translation para nome da categoria em inglês, "
        "tipagem de dimensões físicas, correção de typos do dataset original (lenght → length). "
        "Fontes: olist_products_dataset.csv + product_category_name_translation.csv."
    ),
    columns=[
        ("product_id",                  "Identificador único do produto."),
        ("product_category_name",       "Nome da categoria em português — conforme dataset original."),
        ("category_name_en",            "Nome da categoria traduzido para inglês via product_category_translation. Pode ser nulo para categorias sem tradução."),
        ("product_weight_g",            "Peso do produto em gramas."),
        ("product_length_cm",           "Comprimento do produto em centímetros."),
        ("product_height_cm",           "Altura do produto em centímetros."),
        ("product_width_cm",            "Largura do produto em centímetros."),
        ("product_photos_qty",          "Quantidade de fotos publicadas do produto."),
        ("product_description_length",  "Quantidade de caracteres na descrição do produto. Coluna renomeada (typo original: product_description_lenght)."),
        ("product_name_length",         "Quantidade de caracteres no nome do produto. Coluna renomeada (typo original: product_name_lenght)."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Silver — sellers

# COMMAND ----------

apply_metadata(
    catalog=SILVER_CATALOG,
    schema=OLIST_SCHEMA,
    table="sellers",
    table_comment=(
        "Vendedores cadastrados no e-commerce Olist. "
        "Camada Silver: normalização de cidade e estado, deduplicação por seller_id. "
        "Fonte: olist_sellers_dataset.csv."
    ),
    columns=[
        ("seller_id",       "Identificador único do vendedor."),
        ("seller_city",     "Cidade do vendedor — normalizada para lowercase e sem espaços extras."),
        ("seller_state",    "UF do vendedor — normalizada para uppercase (ex: SP, RJ)."),
        ("zip_code_prefix", "Prefixo do CEP do vendedor (5 dígitos)."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Gold — customer_360

# COMMAND ----------

apply_metadata(
    catalog=GOLD_CATALOG,
    schema=OLIST_SCHEMA,
    table="customer_360",
    table_comment=(
        "Tabela analítica consolidada por cliente único (customer_unique_id). "
        "Camada Gold: uma linha por comprador com métricas de volume, recência, frequência, "
        "experiência de entrega, comportamento de compra e segmentação RFM. "
        "Fonte: cruzamento de todas as tabelas Silver do schema olist. "
        "Pergunta central respondida: quais as características dos clientes que mais compram?"
    ),
    columns=[
        # Identificação
        ("customer_unique_id",      "Identificador único do comprador — chave primária desta tabela."),
        ("customer_state",          "UF do cliente (uppercase)."),
        ("customer_city",           "Cidade do cliente (lowercase)."),
        ("zip_code_prefix",         "Prefixo do CEP do cliente (5 dígitos)."),
        # Volume
        ("total_orders",            "Total de pedidos distintos realizados pelo cliente."),
        ("total_items",             "Total de itens comprados em todos os pedidos."),
        ("total_revenue",           "Soma do valor dos produtos (sem frete) em R$."),
        ("total_freight",           "Soma dos fretes pagos em R$."),
        ("total_paid",              "Soma total paga (produtos + frete) em R$. Métrica principal de valor do cliente."),
        ("avg_order_value",         "Ticket médio por pedido em R$ (total_paid / total_orders)."),
        ("avg_items_per_order",     "Média de itens por pedido."),
        # Tempo / Recência
        ("first_purchase_date",     "Data do primeiro pedido realizado pelo cliente."),
        ("last_purchase_date",      "Data do pedido mais recente realizado pelo cliente."),
        ("days_since_last_order",   "Dias entre o último pedido e a data máxima do dataset. Menor valor = cliente mais recente."),
        ("customer_lifetime_days",  "Dias entre o primeiro e o último pedido. Zero para clientes com compra única."),
        # Experiência de entrega
        ("avg_days_to_deliver",     "Média de dias corridos entre a compra e a entrega ao cliente."),
        ("avg_delivery_delay",      "Média de dias de atraso em relação à data estimada. Positivo = atrasou, negativo = adiantou."),
        ("pct_late_orders",         "Proporção de pedidos que chegaram após a data estimada (0.0 a 1.0)."),
        # Comportamento
        ("distinct_categories",     "Número de categorias de produto distintas compradas pelo cliente."),
        ("top_category",            "Categoria com maior número de itens comprados pelo cliente (em inglês)."),
        ("preferred_payment",       "Forma de pagamento com maior valor total utilizada pelo cliente."),
        ("avg_installments",        "Média de parcelas por pagamento."),
        # RFM
        ("rfm_recency_score",       "Score de recência de 1 a 4 (ntile). 4 = comprou mais recentemente."),
        ("rfm_frequency_score",     "Score de frequência de 1 a 4 (ntile). 4 = mais pedidos realizados."),
        ("rfm_monetary_score",      "Score monetário de 1 a 4 (ntile). 4 = maior valor total pago."),
        ("rfm_segment",             "Segmento RFM derivado dos três scores: Champions, Loyal, At Risk, Promising, Lost."),
        # Review
        ("avg_review_score",        "Nota média das avaliações dadas pelo cliente (1 a 5)."),
    ],
)

# COMMAND ----------

# MAGIC %md ## Resumo

# COMMAND ----------

print("✅ Metadados aplicados com sucesso!")
print(f"\nSilver: {SILVER_CATALOG}.{OLIST_SCHEMA}")
for t in ["customers", "orders", "order_items", "order_payments", "order_reviews", "products", "sellers"]:
    print(f"   • {t}")

print(f"\nGold: {GOLD_CATALOG}.{OLIST_SCHEMA}")
print(f"   • customer_360")
