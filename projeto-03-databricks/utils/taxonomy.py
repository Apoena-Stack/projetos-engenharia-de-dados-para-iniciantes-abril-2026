"""
utils/taxonomy.py
~~~~~~~~~~~~~~~~~
Convenções de nomenclatura e cast de tipos para a camada Silver.

REGRAS DE TAXONOMIA
-------------------
Prefixos de domínio:
  ord_      → Orders
  item_     → Order Items
  pay_      → Payments
  rev_      → Reviews
  cust_     → Customers
  seller_   → Sellers
  prod_     → Products
  cat_      → Categories
  geo_      → Geolocation

Sufixos semânticos:
  _id       → identificador único (string / UUID)
  _cd       → código externo (ex: zip code, status code)
  _nm       → nome / label textual
  _at       → timestamp com hora (TimestampType)
  _dt       → data sem hora (DateType)
  _qty      → quantidade inteira
  _amt      → valor monetário (DecimalType / DoubleType)
  _days     → duração em dias (IntegerType)
  _score    → score numérico (DoubleType ou IntegerType)
  _flag     → boolean 0/1 (IntegerType)
  _pct      → percentual (DoubleType)
  _lat      → latitude
  _lng      → longitude
  _rank     → posição ordinal
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    TimestampType, DateType, IntegerType,
    DoubleType, StringType, DecimalType,
)
from typing import Dict


# ---------------------------------------------------------------------------
# Renaming por tabela
# ---------------------------------------------------------------------------

# Mapeia nome original (CSV) → nome padronizado (Silver)
RENAME_MAP: Dict[str, Dict[str, str]] = {
    "orders": {
        "order_id":                        "ord_id",
        "customer_id":                     "cust_id",
        "order_status":                    "ord_status_cd",
        "order_purchase_timestamp":        "ord_purchase_at",
        "order_approved_at":               "ord_approved_at",
        "order_delivered_carrier_date":    "ord_carrier_pickup_at",
        "order_delivered_customer_date":   "ord_delivered_at",
        "order_estimated_delivery_date":   "ord_estimated_delivery_at",
    },
    "order_items": {
        "order_id":           "ord_id",
        "order_item_id":      "item_seq_id",
        "product_id":         "prod_id",
        "seller_id":          "seller_id",
        "shipping_limit_date":"item_shipping_limit_at",
        "price":              "item_price_amt",
        "freight_value":      "item_freight_amt",
    },
    "order_payments": {
        "order_id":                "ord_id",
        "payment_sequential":      "pay_seq_id",
        "payment_type":            "pay_type_cd",
        "payment_installments":    "pay_installments_qty",
        "payment_value":           "pay_value_amt",
    },
    "order_reviews": {
        "review_id":                "rev_id",
        "order_id":                 "ord_id",
        "review_score":             "rev_score",
        "review_comment_title":     "rev_comment_title_nm",
        "review_comment_message":   "rev_comment_message_nm",
        "review_creation_date":     "rev_created_at",
        "review_answer_timestamp":  "rev_answered_at",
    },
    "customers": {
        "customer_id":               "cust_id",
        "customer_unique_id":        "cust_unique_id",
        "customer_zip_code_prefix":  "cust_zip_cd",
        "customer_city":             "cust_city_nm",
        "customer_state":            "cust_state_cd",
    },
    "sellers": {
        "seller_id":               "seller_id",
        "seller_zip_code_prefix":  "seller_zip_cd",
        "seller_city":             "seller_city_nm",
        "seller_state":            "seller_state_cd",
    },
    "products": {
        "product_id":                   "prod_id",
        "product_category_name":        "prod_category_nm",
        "product_name_lenght":          "prod_name_length_qty",
        "product_description_lenght":   "prod_desc_length_qty",
        "product_photos_qty":           "prod_photos_qty",
        "product_weight_g":             "prod_weight_g_qty",
        "product_length_cm":            "prod_length_cm_qty",
        "product_height_cm":            "prod_height_cm_qty",
        "product_width_cm":             "prod_width_cm_qty",
    },
    "category_translation": {
        "product_category_name":            "prod_category_nm",
        "product_category_name_english":    "prod_category_en_nm",
    },
    "geolocation": {
        "geolocation_zip_code_prefix": "geo_zip_cd",
        "geolocation_lat":             "geo_lat",
        "geolocation_lng":             "geo_lng",
        "geolocation_city":            "geo_city_nm",
        "geolocation_state":           "geo_state_cd",
    },
}


# ---------------------------------------------------------------------------
# Cast de tipos por tabela
# ---------------------------------------------------------------------------

CAST_MAP: Dict[str, Dict[str, object]] = {
    "orders": {
        "ord_purchase_at":         TimestampType(),
        "ord_approved_at":         TimestampType(),
        "ord_carrier_pickup_at":   TimestampType(),
        "ord_delivered_at":        TimestampType(),
        "ord_estimated_delivery_at": TimestampType(),
    },
    "order_items": {
        "item_seq_id":         IntegerType(),
        "item_price_amt":      DoubleType(),
        "item_freight_amt":    DoubleType(),
        "item_shipping_limit_at": TimestampType(),
    },
    "order_payments": {
        "pay_seq_id":              IntegerType(),
        "pay_installments_qty":    IntegerType(),
        "pay_value_amt":           DoubleType(),
    },
    "order_reviews": {
        "rev_score":        IntegerType(),
        "rev_created_at":   TimestampType(),
        "rev_answered_at":  TimestampType(),
    },
    "geolocation": {
        "geo_lat": DoubleType(),
        "geo_lng": DoubleType(),
    },
    "products": {
        "prod_name_length_qty":    IntegerType(),
        "prod_desc_length_qty":    IntegerType(),
        "prod_photos_qty":         IntegerType(),
        "prod_weight_g_qty":       DoubleType(),
        "prod_length_cm_qty":      DoubleType(),
        "prod_height_cm_qty":      DoubleType(),
        "prod_width_cm_qty":       DoubleType(),
    },
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def apply_rename(df: DataFrame, table_key: str) -> DataFrame:
    """Renomeia colunas conforme o RENAME_MAP para a tabela informada."""
    rename_rules = RENAME_MAP.get(table_key, {})
    for old_name, new_name in rename_rules.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)
    return df


def apply_casts(df: DataFrame, table_key: str) -> DataFrame:
    """Faz os casts de tipo conforme o CAST_MAP para a tabela informada."""
    cast_rules = CAST_MAP.get(table_key, {})
    for col_name, dtype in cast_rules.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(dtype))
    return df


def apply_taxonomy(df: DataFrame, table_key: str) -> DataFrame:
    """Aplica rename + cast em sequência."""
    df = apply_rename(df, table_key)
    df = apply_casts(df, table_key)
    return df
