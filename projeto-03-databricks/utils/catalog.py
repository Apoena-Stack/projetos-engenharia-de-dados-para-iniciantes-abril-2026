"""
utils/catalog.py
~~~~~~~~~~~~~~~~
Helpers para registrar metadados no Unity Catalog via COMMENT ON.
Compatível com Databricks Runtime 13+ (Unity Catalog obrigatório).
"""

from pyspark.sql import SparkSession


# ---------------------------------------------------------------------------
# Metadados por tabela e coluna
# ---------------------------------------------------------------------------

# Estrutura:
# TABLE_METADATA[table_full_name] = {
#   "_table_comment": "...",
#   "col_name": {"comment": "...", "tags": {"domain": "...", "pii": "..."}}
# }

TABLE_METADATA = {
    # ------------------------------------------------------------------
    "silver.orders": {
        "_table_comment": "Pedidos Olist — camada Silver. Contém ciclo de vida de cada pedido desde a compra até a entrega.",
        "ord_id":                    {"comment": "Identificador único do pedido (UUID). Chave primária.", "domain": "orders", "pii": "false"},
        "cust_id":                   {"comment": "Referência ao cliente. FK para silver.customers.", "domain": "orders", "pii": "false"},
        "ord_status_cd":             {"comment": "Status do pedido: created, approved, processing, shipped, delivered, canceled, unavailable.", "domain": "orders", "pii": "false"},
        "ord_purchase_at":           {"comment": "Timestamp de quando o cliente finalizou a compra.", "domain": "orders", "pii": "false"},
        "ord_approved_at":           {"comment": "Timestamp de aprovação do pagamento.", "domain": "orders", "pii": "false"},
        "ord_carrier_pickup_at":     {"comment": "Timestamp de coleta pela transportadora.", "domain": "orders", "pii": "false"},
        "ord_delivered_at":          {"comment": "Timestamp de entrega ao cliente. Nulo se ainda não entregue.", "domain": "orders", "pii": "false"},
        "ord_estimated_delivery_at": {"comment": "Data estimada de entrega informada ao cliente no momento da compra.", "domain": "orders", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.order_items": {
        "_table_comment": "Itens dos pedidos — camada Silver. Um pedido pode ter múltiplos itens.",
        "ord_id":               {"comment": "Referência ao pedido. FK para silver.orders.", "domain": "order_items", "pii": "false"},
        "item_seq_id":          {"comment": "Sequência do item dentro do pedido (começa em 1).", "domain": "order_items", "pii": "false"},
        "prod_id":              {"comment": "Referência ao produto. FK para silver.products.", "domain": "order_items", "pii": "false"},
        "seller_id":            {"comment": "Referência ao vendedor. FK para silver.sellers.", "domain": "order_items", "pii": "false"},
        "item_shipping_limit_at": {"comment": "Prazo limite para envio do item pelo vendedor.", "domain": "order_items", "pii": "false"},
        "item_price_amt":       {"comment": "Preço unitário do item em BRL.", "domain": "order_items", "pii": "false"},
        "item_freight_amt":     {"comment": "Valor do frete para este item em BRL.", "domain": "order_items", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.order_payments": {
        "_table_comment": "Pagamentos dos pedidos — camada Silver. Suporta pagamentos divididos (múltiplas formas).",
        "ord_id":               {"comment": "Referência ao pedido. FK para silver.orders.", "domain": "payments", "pii": "false"},
        "pay_seq_id":           {"comment": "Sequência do pagamento (1 = principal).", "domain": "payments", "pii": "false"},
        "pay_type_cd":          {"comment": "Tipo de pagamento: credit_card, boleto, voucher, debit_card.", "domain": "payments", "pii": "false"},
        "pay_installments_qty": {"comment": "Número de parcelas.", "domain": "payments", "pii": "false"},
        "pay_value_amt":        {"comment": "Valor pago nesta linha de pagamento em BRL.", "domain": "payments", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.order_reviews": {
        "_table_comment": "Avaliações de pedidos — camada Silver. Fonte principal para análise de satisfação.",
        "rev_id":                   {"comment": "Identificador da avaliação (UUID).", "domain": "reviews", "pii": "false"},
        "ord_id":                   {"comment": "Referência ao pedido avaliado. FK para silver.orders.", "domain": "reviews", "pii": "false"},
        "rev_score":                {"comment": "Nota dada pelo cliente: 1 (péssimo) a 5 (ótimo).", "domain": "reviews", "pii": "false"},
        "rev_comment_title_nm":     {"comment": "Título do comentário deixado pelo cliente. Pode ser nulo.", "domain": "reviews", "pii": "true"},
        "rev_comment_message_nm":   {"comment": "Texto completo do comentário. Pode conter dados pessoais implícitos.", "domain": "reviews", "pii": "true"},
        "rev_created_at":           {"comment": "Data de criação do survey enviado ao cliente.", "domain": "reviews", "pii": "false"},
        "rev_answered_at":          {"comment": "Timestamp de quando o cliente respondeu.", "domain": "reviews", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.customers": {
        "_table_comment": "Clientes Olist — camada Silver. customer_id é por pedido; cust_unique_id identifica o indivíduo.",
        "cust_id":        {"comment": "ID do cliente por pedido (não é o indivíduo). FK para silver.orders.", "domain": "customers", "pii": "false"},
        "cust_unique_id": {"comment": "ID único do indivíduo. Um mesmo cust_unique_id pode ter N cust_ids.", "domain": "customers", "pii": "true"},
        "cust_zip_cd":    {"comment": "Prefixo do CEP do cliente (5 dígitos).", "domain": "customers", "pii": "true"},
        "cust_city_nm":   {"comment": "Cidade do cliente.", "domain": "customers", "pii": "false"},
        "cust_state_cd":  {"comment": "UF do cliente (2 letras).", "domain": "customers", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.sellers": {
        "_table_comment": "Vendedores Olist — camada Silver.",
        "seller_id":       {"comment": "Identificador único do vendedor (UUID).", "domain": "sellers", "pii": "false"},
        "seller_zip_cd":   {"comment": "Prefixo do CEP do vendedor (5 dígitos).", "domain": "sellers", "pii": "false"},
        "seller_city_nm":  {"comment": "Cidade do vendedor.", "domain": "sellers", "pii": "false"},
        "seller_state_cd": {"comment": "UF do vendedor (2 letras).", "domain": "sellers", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.products": {
        "_table_comment": "Produtos Olist — camada Silver. Inclui dimensões físicas e metadados de catálogo.",
        "prod_id":              {"comment": "Identificador único do produto (UUID).", "domain": "products", "pii": "false"},
        "prod_category_nm":     {"comment": "Categoria do produto em português.", "domain": "products", "pii": "false"},
        "prod_name_length_qty": {"comment": "Número de caracteres no nome do produto.", "domain": "products", "pii": "false"},
        "prod_desc_length_qty": {"comment": "Número de caracteres na descrição do produto.", "domain": "products", "pii": "false"},
        "prod_photos_qty":      {"comment": "Número de fotos do produto no catálogo.", "domain": "products", "pii": "false"},
        "prod_weight_g_qty":    {"comment": "Peso do produto em gramas.", "domain": "products", "pii": "false"},
        "prod_length_cm_qty":   {"comment": "Comprimento em centímetros.", "domain": "products", "pii": "false"},
        "prod_height_cm_qty":   {"comment": "Altura em centímetros.", "domain": "products", "pii": "false"},
        "prod_width_cm_qty":    {"comment": "Largura em centímetros.", "domain": "products", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.category_translation": {
        "_table_comment": "Tradução de categorias PT→EN — camada Silver.",
        "prod_category_nm":    {"comment": "Nome da categoria em português.", "domain": "products", "pii": "false"},
        "prod_category_en_nm": {"comment": "Nome da categoria em inglês.", "domain": "products", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "silver.geolocation": {
        "_table_comment": "Geolocalização por CEP — camada Silver. Múltiplas coordenadas por CEP (usar agregação).",
        "geo_zip_cd":    {"comment": "Prefixo do CEP (5 dígitos).", "domain": "geolocation", "pii": "false"},
        "geo_lat":       {"comment": "Latitude WGS-84.", "domain": "geolocation", "pii": "false"},
        "geo_lng":       {"comment": "Longitude WGS-84.", "domain": "geolocation", "pii": "false"},
        "geo_city_nm":   {"comment": "Cidade associada ao CEP.", "domain": "geolocation", "pii": "false"},
        "geo_state_cd":  {"comment": "UF associada ao CEP (2 letras).", "domain": "geolocation", "pii": "false"},
    },
    # ------------------------------------------------------------------
    "gold.delivery_satisfaction_metrics": {
        "_table_comment": (
            "Tabela gold para análise de hipótese: 'Delivery performance is key driver of satisfaction variation'. "
            "Granularidade: 1 linha por pedido. "
            "Combina dados de entrega, avaliação, cliente, vendedor e produto."
        ),
        "ord_id":                     {"comment": "Chave do pedido.", "domain": "gold", "pii": "false"},
        "cust_state_cd":              {"comment": "UF do cliente.", "domain": "gold", "pii": "false"},
        "seller_state_cd":            {"comment": "UF do vendedor.", "domain": "gold", "pii": "false"},
        "prod_category_en_nm":        {"comment": "Categoria do produto em inglês.", "domain": "gold", "pii": "false"},
        "pay_type_cd":                {"comment": "Tipo de pagamento principal do pedido.", "domain": "gold", "pii": "false"},
        "ord_purchase_at":            {"comment": "Timestamp da compra.", "domain": "gold", "pii": "false"},
        "ord_estimated_delivery_at":  {"comment": "Data estimada de entrega.", "domain": "gold", "pii": "false"},
        "ord_delivered_at":           {"comment": "Data real de entrega.", "domain": "gold", "pii": "false"},
        "delivery_days_actual":       {"comment": "Dias corridos entre compra e entrega real.", "domain": "gold", "pii": "false"},
        "delivery_days_estimated":    {"comment": "Dias corridos entre compra e entrega estimada.", "domain": "gold", "pii": "false"},
        "delivery_delay_days":        {"comment": "Atraso em dias (positivo = atrasou, negativo = adiantou).", "domain": "gold", "pii": "false"},
        "delivery_delay_flag":        {"comment": "1 se o pedido atrasou, 0 caso contrário.", "domain": "gold", "pii": "false"},
        "delivery_ontime_flag":       {"comment": "1 se o pedido foi entregue no prazo ou antes.", "domain": "gold", "pii": "false"},
        "rev_score":                  {"comment": "Nota do cliente: 1–5.", "domain": "gold", "pii": "false"},
        "rev_score_bucket":           {"comment": "Bucket da nota: detractor (1-2), neutral (3), promoter (4-5).", "domain": "gold", "pii": "false"},
        "total_items_qty":            {"comment": "Total de itens no pedido.", "domain": "gold", "pii": "false"},
        "ord_total_amt":              {"comment": "Valor total dos itens (sem frete) em BRL.", "domain": "gold", "pii": "false"},
        "ord_total_freight_amt":      {"comment": "Valor total do frete em BRL.", "domain": "gold", "pii": "false"},
    },
}


# ---------------------------------------------------------------------------
# Funções de registro
# ---------------------------------------------------------------------------

def register_table_metadata(spark: SparkSession, catalog: str, table_full_name: str) -> None:
    """
    Aplica COMMENT ON TABLE e COMMENT ON COLUMN para uma tabela Silver/Gold.
    table_full_name deve ser no formato 'schema.table', ex: 'silver.orders'.
    """
    meta = TABLE_METADATA.get(table_full_name)
    if not meta:
        print(f"WARN: Sem metadados registrados para '{table_full_name}'. Pulando.")
        return

    full_ref = f"{catalog}.{table_full_name}"

    # Comentário da tabela
    table_comment = meta.get("_table_comment", "")
    if table_comment:
        spark.sql(f"COMMENT ON TABLE {full_ref} IS '{_escape(table_comment)}'")

    # Comentários de coluna + tags
    for col_name, col_meta in meta.items():
        if col_name.startswith("_"):
            continue
        comment = col_meta.get("comment", "")
        domain = col_meta.get("domain", "")
        pii = col_meta.get("pii", "false")

        full_comment = comment
        if domain:
            full_comment += f" [domain={domain}]"
        if pii:
            full_comment += f" [pii={pii}]"

        spark.sql(
            f"ALTER TABLE {full_ref} ALTER COLUMN {col_name} "
            f"COMMENT '{_escape(full_comment)}'"
        )

    print(f"INFO: Metadados registrados para '{full_ref}'.")


def register_all_silver(spark: SparkSession, catalog: str) -> None:
    """Registra metadados para todas as tabelas Silver."""
    silver_tables = [k for k in TABLE_METADATA if k.startswith("silver.")]
    for t in silver_tables:
        register_table_metadata(spark, catalog, t)


def register_gold(spark: SparkSession, catalog: str) -> None:
    """Registra metadados para a tabela Gold principal."""
    register_table_metadata(spark, catalog, "gold.delivery_satisfaction_metrics")


# ---------------------------------------------------------------------------
# Helpers internos
# ---------------------------------------------------------------------------

def _escape(text: str) -> str:
    """Escapa aspas simples para uso em SQL COMMENT."""
    return text.replace("'", "\\'")
