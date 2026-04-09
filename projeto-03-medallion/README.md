# projeto-03-medallion

Pipeline **Bronze → Silver → Gold** com **PySpark nativo do Databricks** sobre o dataset [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

## Estrutura de notebooks

```
projeto-03-medallion/
├── _config.py                         ← Paths e constantes (incluído via %run)
│
├── bronze/
│   ├── customers.py
│   ├── orders.py
│   ├── order_items.py
│   ├── order_payments.py
│   ├── order_reviews.py
│   ├── products.py
│   ├── sellers.py
│   ├── product_category_translation.py
│   └── geolocation.py
│
├── silver/
│   ├── customers.py
│   ├── orders.py
│   ├── order_items.py
│   ├── order_payments.py
│   ├── order_reviews.py
│   ├── products.py                    ← faz join com product_category_translation
│   └── sellers.py
│
├── gold/
│   └── customer_360.py                ← tabela consolidada (30+ métricas + RFM)
│
└── analysis/
    └── customer_analysis.py           ← análise exploratória via display()
```

## Setup no Databricks

### 1. Upload dos dados

Faça upload dos CSVs do Kaggle para a External Location S3:

```
s3://apoena-stack-lakehouse-prd/raw/olist_customers_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_orders_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_order_items_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_order_payments_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_order_reviews_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_products_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/olist_sellers_dataset.csv
s3://apoena-stack-lakehouse-prd/raw/product_category_name_translation.csv
s3://apoena-stack-lakehouse-prd/raw/olist_geolocation_dataset.csv
```

Via AWS CLI:
```bash
aws s3 cp ./data/raw/ s3://apoena-stack-lakehouse-prd/raw/ --recursive
```

Via Databricks CLI:
```bash
databricks fs cp ./data/raw/ s3://apoena-stack-lakehouse-prd/raw/ --recursive
```

> ⚠️ O cluster precisa ter permissão de acesso à External Location `s3://apoena-stack-lakehouse-prd`
> configurada no Unity Catalog. Verifique com o admin do workspace.

### 2. Importar via Databricks Repos

1. No workspace, vá em **Repos → Add Repo**
2. Cole a URL do repositório Git
3. Os notebooks aparecerão automaticamente

### 3. Ajustar o path base (se necessário)

Em `_config.py`, o path já está configurado para a External Location:
```python
BASE_PATH = "s3://apoena-stack-lakehouse-prd"
```

### 4. Ordem de execução

Execute na seguinte sequência:

**Bronze** (qualquer ordem, independentes):
```
bronze/customers → bronze/orders → bronze/order_items
bronze/order_payments → bronze/order_reviews → bronze/products
bronze/sellers → bronze/product_category_translation
```

**Silver** (products depende de product_category_translation no Bronze):
```
silver/customers → silver/orders → silver/order_items
silver/order_payments → silver/order_reviews → silver/products → silver/sellers
```

**Gold:**
```
gold/customer_360
```

**Análise:**
```
analysis/customer_analysis
```

## Arquitetura Medallion

| Camada | Storage | Responsabilidade |
|--------|---------|-----------------|
| **Bronze** | `s3://apoena-stack-lakehouse-prd/bronze/<tabela>/` (Delta) | Espelho fiel do CSV + metadados de ingestão |
| **Silver** | `s3://apoena-stack-lakehouse-prd/silver/<tabela>/` (Delta) | Limpeza, tipagem, deduplicação |
| **Gold** | `s3://apoena-stack-lakehouse-prd/gold/customer_360/` (Delta) | Tabela analítica consolidada por cliente |

## Tabela Gold: `customer_360`

Uma linha por `customer_unique_id` com:
- **Volume:** `total_orders`, `total_paid`, `avg_order_value`
- **Recência:** `days_since_last_order`, `first_purchase_date`, `last_purchase_date`
- **Experiência:** `avg_review_score`, `avg_days_to_deliver`, `pct_late_orders`
- **Comportamento:** `top_category`, `distinct_categories`, `preferred_payment`
- **RFM:** `rfm_recency_score`, `rfm_frequency_score`, `rfm_monetary_score`, `rfm_segment`

**Segmentos:** Champions · Loyal · At Risk · Promising · Lost
