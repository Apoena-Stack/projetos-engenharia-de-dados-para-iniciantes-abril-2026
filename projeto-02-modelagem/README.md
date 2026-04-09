# Projeto ao Vivo — Pipeline OLTP → OLAP com dbt + PostgreSQL

Pipeline completo de dados construído ao vivo, simulando o ambiente real de uma loja de eletrônicos fictícia chamada **TechShop**. O projeto cobre desde a criação do banco transacional (OLTP) até a modelagem dimensional (OLAP) via **dbt**, passando por três camadas: Raw, Staging e OLAP (Star Schema).

---

## Visão Geral da Arquitetura

```
PostgreSQL (schema: oltp)          dbt_vendas
┌──────────────────────┐     ┌─────────────────────────────────────────────┐
│  OLTP — TechShop     │     │  raw.*          staging.*       olap.*       │
│                      │     │                                              │
│  categorias          │────▶│  raw_categorias                              │
│  produtos            │────▶│  raw_produtos ──▶ stg_produtos ──▶ dim_produtos
│  clientes            │────▶│  raw_clientes ──▶ stg_clientes ──▶ dim_clientes
│  vendedores          │────▶│  raw_vendedores──▶ stg_vendedores──▶ dim_vendedor
│  pedidos             │────▶│  raw_pedidos  ──▶ stg_pedidos  ──┐           │
│  itens_pedido        │────▶│  raw_itens    ──▶ stg_itens    ──┴▶ fato_pedidos
└──────────────────────┘     │                              dim_data (gerada)│
                             └─────────────────────────────────────────────┘
```

---

## Estrutura do Projeto

```
Projeto-aovivo-dbt-apoena/
├── 01_tabelas_oltp.sql        # Cria schema oltp + tabelas + dados base
├── 02_dados_oltp.sql          # Gera 50.000 pedidos via PL/pgSQL
├── requirements.txt           # Dependências Python
└── dbt_vendas/                # Projeto dbt
    ├── dbt_project.yml
    ├── profiles.yml
    └── models/
        ├── sources.yml            # Declaração das fontes OLTP
        ├── raw/                   # Camada 1 — cópia fiel do OLTP
        │   ├── raw_categorias.sql
        │   ├── raw_clientes.sql
        │   ├── raw_itens_pedido.sql
        │   ├── raw_pedidos.sql
        │   ├── raw_produtos.sql
        │   └── raw_vendedores.sql
        ├── staging/               # Camada 2 — limpeza e padronização
        │   ├── stg_clientes.sql
        │   ├── stg_itens_pedido.sql
        │   ├── stg_pedidos.sql
        │   ├── stg_produtos.sql
        │   └── stg_vendedores.sql
        └── olap/                  # Camada 3 — Star Schema
            ├── dim_clientes.sql
            ├── dim_data.sql
            ├── dim_produtos.sql
            ├── dim_vendedor.sql
            ├── fato_pedidos.sql
            └── schemas.yml        # Testes de qualidade
```

---

## Modelagem OLAP — Star Schema

### Tabela Fato

| Tabela | Granularidade | Descrição |
|--------|--------------|-----------|
| `fato_pedidos` | 1 linha = 1 item de pedido | Métricas de venda: quantidade, valor unitário, valor total do item |

### Dimensões

| Dimensão | Surrogate Key | Descrição |
|----------|--------------|-----------|
| `dim_clientes` | `sk_cliente` | Clientes ativos, com cidade e UF padronizados |
| `dim_produtos` | `sk_produto` | Produtos com categoria desnormalizada |
| `dim_vendedor` | `sk_vendedor` | Vendedores com região |
| `dim_data` | `sk_data` (YYYYMMDD) | Calendário de 2023 a 2025 gerado via `generate_series` |

---

## Camadas dbt

### Raw
- Cópia 1:1 das tabelas do schema `oltp`
- Materialização: **table**
- Nenhuma transformação aplicada

### Staging
- Limpeza e padronização dos dados:
  - `trim()` + `initcap()` em nomes
  - `lower()` em e-mails
  - `upper()` em siglas de estado
  - Cast de tipos (`::date`, `::boolean`)
- Filtros de qualidade (ex.: `id_cliente is not null`)

### OLAP
- Construção do Star Schema dimensional
- Surrogate keys via `id` original (ou chave composta `id_pedido || '-' || id_item` na fato)
- Testes dbt: `unique`, `not_null` e `relationships` em todas as FKs da fato

---

## Dados de Exemplo — TechShop

- **6 clientes** (1 inativo)
- **8 produtos** em 3 categorias (Notebooks, Smartphones, Acessórios)
- **3 vendedores** nas regiões Sudeste, Sul e Nordeste
- **50.000 pedidos** gerados aleatoriamente entre Jan/2023 e Dez/2024
- Cada pedido possui 2 ou 3 itens distintos

---

## Como Executar

### 1. Pré-requisitos

- PostgreSQL rodando localmente
- Python 3.9+

### 2. Instalar dependências

```bash
pip install -r requirements.txt
```

### 3. Criar o banco OLTP

Execute os scripts no PostgreSQL na ordem:

```sql
-- Cria tabelas e dados base
\i 01_tabelas_oltp.sql

-- Gera 50.000 pedidos
\i 02_dados_oltp.sql
```

### 4. Configurar o dbt

Edite `dbt_vendas/profiles.yml` com suas credenciais do PostgreSQL:

```yaml
dbt_vendas:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      user: seu_usuario
      password: sua_senha
      port: 5432
      dbname: seu_banco
      schema: public
      threads: 4
```

### 5. Rodar o pipeline dbt

```bash
cd dbt_vendas

# Instalar dependências dbt (se houver)
dbt deps

# Executar todos os modelos
dbt run

# Rodar os testes de qualidade
dbt test

# Gerar documentação
dbt docs generate
dbt docs serve
```

---

## Testes de Qualidade (dbt)

Todos os modelos OLAP possuem testes automáticos:

| Teste | Modelos |
|-------|---------|
| `unique` | Surrogate keys de todas as dimensões e `sk_pedido` da fato |
| `not_null` | Todas as surrogate keys + métricas da fato |
| `relationships` | FKs da `fato_pedidos` para todas as dimensões |

Para rodar:

```bash
dbt test
```

---

## Stack Tecnológica

| Tecnologia | Uso |
|-----------|-----|
| PostgreSQL | Banco de dados (OLTP + OLAP) |
| dbt Core | Transformação e modelagem |
| dbt-postgres | Adapter PostgreSQL para dbt |
| PL/pgSQL | Geração massiva de dados (50k pedidos) |
| Python / SQLAlchemy | Utilitários e ingestão |
