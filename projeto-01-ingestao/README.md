# Currency Ingestion Pipeline

Ingestão horária da [FreeCurrency API](https://freecurrencyapi.com) para MinIO em formato Parquet, orquestrada por Apache Airflow — tudo local via Docker Compose.

## Stack

| Componente | Função |
|---|---|
| **dlt (dlthub)** | Ingestão, normalização e escrita Parquet |
| **Apache Airflow 2.9** | Orquestração e scheduling |
| **MinIO** | Object storage S3-compatible |
| **Docker Compose** | Ambiente local completo |

## Estrutura

```
currency-ingestion/
├── docker-compose.yml
├── .env                        # segredos reais (gitignored)
├── .env.example                # template
├── .gitignore
├── pyproject.toml              # dependências gerenciadas com uv
├── uv.lock                     # lockfile gerado pelo uv (não editar manualmente)
├── dags/
│   └── currency_ingestion_dag.py   # DAG horária
└── ingestion/
    ├── __init__.py
    ├── source.py               # dlt source FreeCurrency API
    └── pipeline.py             # dlt pipeline → MinIO
```

## Como rodar

### 1. Configurar segredos

```bash
cp .env.example .env
# edite .env com suas credenciais
```

### 2. Subir o ambiente

```bash
docker compose build             # constrói a imagem com as dependências (rodar uma vez)
docker compose up airflow-init   # primeiro start: inicializa DB e usuário
docker compose up -d             # sobe tudo em background
```

### 3. Acessar as UIs

| Serviço | URL | Credencial |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | conforme .env |

### 4. Ativar a DAG

No Airflow UI: ative a DAG `freecurrency_hourly_ingestion` e dispare manualmente para testar.

### 5. Verificar os dados

No MinIO Console, o bucket `currency-raw` terá arquivos Parquet em:
```
currency-raw/latest/latest_rates/<load_id>/
```

## Segredos

Os segredos são injetados via `.env` e repassados como variáveis de ambiente para o dlt.
O mapeamento segue a convenção dlt:

| Variável de ambiente | Destino dlt |
|---|---|
| `SOURCES__FREECURRENCY__API_KEY` | `dlt.secrets["sources.freecurrency.api_key"]` |
| `DESTINATION__FILESYSTEM__BUCKET_URL` | bucket de destino |
| `DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID` | MinIO access key |
| `DESTINATION__FILESYSTEM__CREDENTIALS__AWS_SECRET_ACCESS_KEY` | MinIO secret key |
| `DESTINATION__FILESYSTEM__CREDENTIALS__ENDPOINT_URL` | MinIO endpoint |

**Nunca commite o `.env` real** — ele está no `.gitignore`.

## Particionamento

O dlt filesystem escreve no padrão:
```
s3://currency-raw/latest/latest_rates/<load_id>/<arquivo>.parquet
```

Para particionamento por data/hora, utilize uma ferramenta downstream (ex: DuckDB, Spark) ou adapte `dataset_name` na pipeline para incluir a data de execução.
