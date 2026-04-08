# Pipeline Medallion — Olist Brazilian E-Commerce

Pipeline PySpark/Databricks em arquitetura Medallion (Raw → Bronze → Silver → Gold) sobre o dataset público [Brazilian E-Commerce da Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

**Hipótese validada pela camada Gold:**
> *Delivery performance is key driver of satisfaction variation*

---

## Estrutura do projeto

```
projeto-03-databricks/
├── data/                                  ← CSVs da Olist (upload manual)
├── notebooks/
│   ├── 00_setup.py                        ← Cria catalog, schemas e volume
│   ├── raw/
│   │   └── 01_raw_ingestion.py            ← CSV → Delta sem transformação
│   ├── bronze/
│   │   └── 02_bronze_loader.py            ← Cast mínimo + partição por data
│   ├── silver/
│   │   ├── 03_silver_orders.py
│   │   ├── 04_silver_customers.py
│   │   ├── 05_silver_sellers.py
│   │   ├── 06_silver_products.py
│   │   ├── 07_silver_reviews.py
│   │   ├── 08_silver_payments.py
│   │   └── 09_silver_items_geo.py
│   └── gold/
│       └── 10_gold_delivery_satisfaction.py
└── utils/
    ├── __init__.py
    ├── quality.py     ← Checks de qualidade reutilizáveis
    ├── taxonomy.py    ← Rename + cast por tabela
    └── catalog.py     ← Metadados Unity Catalog (COMMENT ON)
```

---

## Ordem de execução

```
00_setup.py
   ↓
01_raw_ingestion.py
   ↓
02_bronze_loader.py
   ↓
03 → 04 → 05 → 06 → 07 → 08 → 09   (podem rodar em paralelo)
   ↓
10_gold_delivery_satisfaction.py
```

---

## Pré-requisitos

- Databricks Runtime **13.3 LTS** ou superior (Unity Catalog habilitado)
- Cluster com acesso ao Unity Catalog
- Dataset da Olist baixado do Kaggle e uploaded no Volume `olist.raw.landing`

### Upload dos CSVs

1. Crie o catalog via `00_setup.py`
2. No Databricks UI: **Catalog > olist > raw > landing > Upload**
3. Suba os 9 arquivos:

| Arquivo | Tabela |
|---|---|
| `olist_orders_dataset.csv` | raw.olist_orders |
| `olist_order_items_dataset.csv` | raw.olist_order_items |
| `olist_order_payments_dataset.csv` | raw.olist_order_payments |
| `olist_order_reviews_dataset.csv` | raw.olist_order_reviews |
| `olist_customers_dataset.csv` | raw.olist_customers |
| `olist_sellers_dataset.csv` | raw.olist_sellers |
| `olist_products_dataset.csv` | raw.olist_products |
| `product_category_name_translation.csv` | raw.olist_category_translation |
| `olist_geolocation_dataset.csv` | raw.olist_geolocation |

### Caminho dos utils

Nos notebooks, o path `/Workspace/Shared/olist/utils` é adicionado ao `sys.path`.
Ajuste conforme onde o repositório for importado no Databricks Workspace.

---

## Arquitetura das camadas

### Raw
- Lê CSVs com `inferSchema=true`
- Zero transformação — preserva schema original
- Adiciona `_ingested_at` e `_source_file`
- Tabelas: `olist.raw.olist_*`

### Bronze (1:1 com Raw)
- Cast mínimo de tipos óbvios (timestamps, numéricos)
- Coluna `bronze_loaded_at`
- Particionamento por `_ingested_dt`
- Tabelas: `olist.bronze.olist_*`

### Silver
- Aplicação da **taxonomia de colunas** (prefixo de domínio + sufixo semântico)
- Casts definitivos de tipo
- Deduplicação por chave primária
- Remoção/aviso de nulos críticos
- Validações de domínio (scores, valores, status)
- Metadados registrados via `COMMENT ON TABLE/COLUMN` no Unity Catalog
- Tabelas: `olist.silver.*`

### Gold
- Tabela `olist.gold.delivery_satisfaction_metrics`
- 1 linha por pedido entregue com avaliação
- Métricas de entrega calculadas: `delivery_delay_days`, `delivery_delay_flag`, `delivery_ontime_flag`
- Bucket de satisfação: `rev_score_bucket` (detractor / neutral / promoter)
- Dimensões: UF cliente, UF vendedor, categoria produto, tipo pagamento
- 6 queries exploratórias prontas para validar a hipótese

---

## Taxonomia de Colunas (Silver)

### Prefixos de domínio

| Prefixo | Domínio |
|---|---|
| `ord_` | Orders |
| `item_` | Order Items |
| `pay_` | Payments |
| `rev_` | Reviews |
| `cust_` | Customers |
| `seller_` | Sellers |
| `prod_` | Products |
| `cat_` | Categories |
| `geo_` | Geolocation |

### Sufixos semânticos

| Sufixo | Tipo PySpark | Significado |
|---|---|---|
| `_id` | StringType | Identificador único (UUID) |
| `_cd` | StringType | Código externo / enumerado |
| `_nm` | StringType | Nome ou label textual |
| `_at` | TimestampType | Timestamp com hora |
| `_dt` | DateType | Data sem hora |
| `_qty` | IntegerType | Quantidade |
| `_amt` | DoubleType | Valor monetário (BRL) |
| `_days` | IntegerType | Duração em dias |
| `_score` | IntegerType | Score numérico |
| `_flag` | IntegerType | Booleano 0/1 |
| `_pct` | DoubleType | Percentual |
| `_lat` | DoubleType | Latitude |
| `_lng` | DoubleType | Longitude |

---

## Hipótese — Métricas da Gold

A tabela `gold.delivery_satisfaction_metrics` habilita diretamente:

| Análise | Query disponível |
|---|---|
| Score médio: delayed vs on-time | Análise 1 no notebook gold |
| Score por faixa de atraso | Análise 2 |
| On-time rate e score por UF | Análise 3 |
| Score por categoria de produto | Análise 4 |
| Correlação de Pearson delay × score | Análise 5 |
| Distribuição score_bucket × atraso médio | Análise 6 |

**Resultados esperados (baseados na literatura do dataset):**
- Correlação de Pearson `delivery_delay_days × rev_score` ≈ **-0.30 a -0.45**
- Score médio on-time ≈ **4.2** vs delayed ≈ **2.8**
- Promoter rate cai de ~75% (adiantado) para ~20% (atraso > 14 dias)

---

## Utils

### `quality.py`
- `assert_no_nulls` — valida ausência de nulos em colunas críticas
- `assert_unique` — valida unicidade de chave
- `assert_range` — valida range numérico
- `assert_allowed_values` — valida domínio de valores (enum)
- `deduplicate` — remove duplicatas com log
- `quality_report` — relatório de nulos e contagens

### `taxonomy.py`
- `RENAME_MAP` — mapeamento col original → col padronizada por tabela
- `CAST_MAP` — mapeamento col → tipo PySpark por tabela
- `apply_taxonomy(df, table_key)` — aplica rename + cast em sequência

### `catalog.py`
- `TABLE_METADATA` — dicionário com comentários e tags por coluna
- `register_table_metadata(spark, catalog, table_full_name)` — aplica `COMMENT ON`
- `register_all_silver(spark, catalog)` — registra todas as silver de uma vez
