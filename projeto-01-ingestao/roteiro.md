# Roteiro de Aula — Pipeline de Cotações do Zero às 2h

## Visão Geral

---

## O que vamos construir (mostrar no início)

```
FreeCurrency API  (https://api.freecurrencyapi.com/v1/latest)
         │
         │  GET ?base_currency=BRL&currencies=EUR,USD,JPY...
         ▼
  [ingestion/source.py]  ←── dlt resource: 1 registro por moeda
         │
         ▼
  [ingestion/pipeline.py] ←── dlt pipeline: formata e carrega Parquet
         │
         ▼
  [MinIO — bucket: currency-raw]  ←── data lake local (S3-compatible)
         │
         ▼
  [dags/currency_ingestion_dag.py] ←── Airflow agenda: toda hora, retry automático
```

**Produto final:** a cada hora, o Airflow aciona a pipeline que busca as cotações de 10 moedas em relação ao BRL e salva um arquivo Parquet no MinIO, com histórico acumulado.

---

## Estrutura de Tempo

| Bloco | Tema | Duração |
|---|---|---|
| 0 | Contexto, setup e estrutura do projeto | 10 min |
| 1 | Consumindo a FreeCurrency API com `requests` | 25 min |
| 2 | dlt: transformando a resposta em pipeline | 30 min |
| 3 | MinIO como data lake e destino da pipeline | 15 min |
| 4 | Orquestração com Airflow | 25 min |
| 5 | Integração final + leitura dos dados | 15 min |

---

## Bloco 0 — Contexto, Setup e Estrutura do Projeto (10 min)

### O problema real

> "Preciso coletar cotações de moedas em relação ao BRL de hora em hora, armazenar cada execução no data lake e garantir que isso rode automaticamente, com retry se falhar."

### Por que cada ferramenta

| Ferramenta | Papel | Analogia |
|---|---|---|
| `requests` | faz a chamada HTTP à API | o carteiro que busca a carta |
| `dlt` | padroniza, valida e carrega | a esteira de produção que embala o produto |
| `MinIO` | guarda os arquivos Parquet | o armazém |
| `Airflow` | agenda e monitora tudo | o gerente de turno que garante que a esteira não parou |

### Estrutura final do projeto (mostrar o diretório)

```
projeto-01-ingestao/
├── docker-compose.yml       # MinIO + Airflow + Postgres — tudo local
├── .env                     # credenciais (nunca vai pro git)
├── .env.example             # template para os alunos
├── pyproject.toml           # dependências gerenciadas com uv
├── uv.lock                  # lockfile gerado pelo uv (não editar manualmente)
├── ingestion/
│   ├── source.py            # ← Bloco 1 e 2: API + dlt resource
│   └── pipeline.py          # ← Bloco 2 e 3: dlt pipeline + MinIO
└── dags/
    └── currency_ingestion_dag.py  # ← Bloco 4: Airflow DAG
```

### Setup — rodar uma vez antes da aula

```bash
cd projeto-01-ingestao
cp .env.example .env
# editar .env com a API key e credenciais MinIO

docker compose build             # constrói a imagem com as dependências (rodar uma vez)
docker compose up airflow-init   # inicializa DB do Airflow + cria usuário admin
docker compose up -d             # sobe tudo em background
```

**Checkpoint:** abrir `localhost:9001` (MinIO) e `localhost:8080` (Airflow) — os dois devem estar vivos.

---

## Bloco 1 — Consumindo a FreeCurrency API (25 min)

### 1.1 — O que a API faz e como ela funciona (5 min)

Mostrar a documentação rapidamente. Pontos a destacar:

- **Endpoint:** `GET https://api.freecurrencyapi.com/v1/latest`
- **Autenticação:** `apikey` como query parameter (não como header — diferente de muitas APIs)
- **Parâmetros úteis:**
  - `base_currency` — moeda base (vamos usar `BRL`)
  - `currencies` — lista separada por vírgula das moedas alvo
- **Formato da resposta:** JSON com uma chave `data` que é um dicionário `{código: taxa}`

```json
{
  "data": {
    "EUR": 0.17823,
    "USD": 0.18912,
    "JPY": 29.4521
  }
}
```

### 1.2 — Primeira chamada — o mínimo funcional (8 min)

```python
# exploração interativa — rodar num script ou REPL
import requests

API_KEY = "sua_key_aqui"

response = requests.get(
    "https://api.freecurrencyapi.com/v1/latest",
    params={
        "apikey": API_KEY,
        "base_currency": "BRL",
        "currencies": "EUR,USD,JPY",
    }
)

print(response.status_code)   # 200
print(response.json())
```

**Conceitos a reforçar:**
- `params` monta a query string automaticamente — não precisa concatenar na URL
- `response.status_code` — o que é 200, 401 (key inválida), 429 (rate limit)
- `response.json()` — transforma o corpo da resposta em dicionário Python

### 1.3 — O problema do formato: de dicionário para tabela (7 min)

A resposta da API vem "de lado" — é um dicionário com `{moeda: taxa}`. Bancos de dados e ferramentas analíticas esperam linhas.

```python
# Como a API responde:
data = {
    "EUR": 0.17823,
    "USD": 0.18912,
    "JPY": 29.4521
}

# Como queremos para análise (formato tabular — uma linha por moeda):
# base_currency | target_currency | rate     | extracted_at
# BRL           | EUR             | 0.17823  | 2025-04-10T14:00:00Z
# BRL           | USD             | 0.18912  | 2025-04-10T14:00:00Z
# BRL           | JPY             | 29.4521  | 2025-04-10T14:00:00Z
```

**Mostrando a transformação:**

```python
from datetime import datetime, timezone

extracted_at = datetime.now(timezone.utc).isoformat()

registros = []
for target_currency, rate in data.items():
    registros.append({
        "base_currency": "BRL",
        "target_currency": target_currency,
        "rate": rate,
        "extracted_at": extracted_at,
    })

for r in registros:
    print(r)
```

**Conceito chave:** `extracted_at` não vem da API — é a gente que gera. Por quê? Para saber **quando** aquela cotação foi capturada, já que a API só nos dá o valor atual.

### 1.4 — Adicionando tratamento de erro (5 min)

```python
# Sem tratamento — se der 401, o código trava com um KeyError no .json()
response = requests.get(url, params=params)
data = response.json()["data"]   # ERRO se a API retornou {"message": "Invalid API key"}

# Com tratamento correto
response = requests.get(url, params=params, timeout=30)
response.raise_for_status()   # lança HTTPError se status != 2xx

data = response.json().get("data", {})
```

**Mostrar na prática:** passar uma API key inválida e ver o que acontece com e sem `raise_for_status()`.

---

## Bloco 2 — dlt: Transformando Isso em Pipeline (30 min)

### 2.1 — Por que não basta o `requests`? (5 min)

Demonstração do problema: rodar o script do bloco anterior duas vezes.

```python
# Sem dlt — o que acontece quando você roda duas vezes?
registros_rodada_1 = [{"base": "BRL", "target": "USD", "rate": 0.189, ...}]
registros_rodada_2 = [{"base": "BRL", "target": "USD", "rate": 0.191, ...}]  # mudou!

# Onde você salva? Numa lista em memória? Num CSV que você sobrescreve?
# Como sabe quais já foram salvos?
# O que acontece se der erro na metade?
```

**O que o dlt resolve:**

| Problema | Sem dlt | Com dlt |
|---|---|---|
| Onde salvar | você decide e implementa | configuração de destino |
| Schema do arquivo | você define na mão | inferido automaticamente |
| Falha parcial | dados podem se perder | checkpoint por load_id |
| Formato do arquivo | `json.dump`, `csv.writer`... | Parquet nativo com pyarrow |
| Histórico de execuções | você gerencia | `write_disposition="append"` |

### 2.2 — O conceito de `resource` e `source` (5 min)

**Analogia:** pense num restaurante.
- O `resource` é um prato — tem nome, tem ingredientes (dados), tem modo de preparo (a função `yield`)
- O `source` é o cardápio — agrupa pratos relacionados
- O `pipeline` é a entrega — sabe para onde mandar e como formatar

```
@dlt.source("freecurrency")         ← cardápio
    └── @dlt.resource("latest_rates") ← prato
            └── yield {registro}       ← ingrediente
```

### 2.3 — Construindo o `source.py` peça por peça (15 min)

**Passo 1 — resource mínimo:**

```python
import dlt
import requests
from typing import Iterator

@dlt.resource(name="latest_rates", write_disposition="append")
def latest_rates(api_key: str, base_currency: str, currencies: str) -> Iterator[dict]:
    response = requests.get(
        "https://api.freecurrencyapi.com/v1/latest",
        params={"apikey": api_key, "base_currency": base_currency, "currencies": currencies},
        timeout=30,
    )
    response.raise_for_status()

    data = response.json().get("data", {})

    # yield em vez de return — é um gerador
    # o dlt processa cada item conforme chegam, não espera tudo na memória
    for target_currency, rate in data.items():
        yield {
            "base_currency": base_currency,
            "target_currency": target_currency,
            "rate": rate,
        }
```

**Pausa para explicar `yield` vs `return`:**

```python
# return — entrega tudo de uma vez
def com_return():
    return [1, 2, 3]       # cria a lista inteira na memória

# yield — entrega um por vez (gerador)
def com_yield():
    yield 1                # pausa aqui
    yield 2                # retoma aqui na próxima chamada
    yield 3

# Para 10 moedas não faz diferença.
# Para 10 milhões de registros, faz toda a diferença do mundo.
```

**Passo 2 — adicionar `extracted_at` e o `source`:**

```python
from datetime import datetime, timezone
from dlt.sources import DltResource

BASE_URL = "https://api.freecurrencyapi.com/v1"
DEFAULT_CURRENCIES = "EUR,GBP,JPY,USD,ARS,CLP,COP,MXN,CAD,AUD"

@dlt.resource(name="latest_rates", write_disposition="append")
def latest_rates(api_key: str, base_currency: str, currencies: str) -> Iterator[dict]:
    response = requests.get(
        f"{BASE_URL}/latest",
        params={"apikey": api_key, "base_currency": base_currency, "currencies": currencies},
        timeout=30,
    )
    response.raise_for_status()

    data = response.json().get("data", {})
    extracted_at = datetime.now(timezone.utc).isoformat()   # ← adicionado

    for target_currency, rate in data.items():
        yield {
            "base_currency": base_currency,
            "target_currency": target_currency,
            "rate": rate,
            "extracted_at": extracted_at,   # ← adicionado
        }

@dlt.source(name="freecurrency")
def freecurrency_source(
    api_key: str = dlt.secrets.value,   # ← lê de SOURCES__FREECURRENCY__API_KEY
    base_currency: str = "BRL",
    currencies: str = DEFAULT_CURRENCIES,
) -> DltResource:
    return latest_rates(api_key=api_key, base_currency=base_currency, currencies=currencies)
```

**Destacar:** `dlt.secrets.value` — o dlt tem um sistema próprio de segredos que lê variáveis de ambiente com o prefixo `SOURCES__<nome_do_source>__`. Assim a API key nunca fica no código.

### 2.4 — `write_disposition`: o comportamento do dado (5 min)

```python
# append  → cada execução ACUMULA registros novos
#           ideal para séries temporais (cotações hora a hora)
#           execução 1: 10 linhas, execução 2: +10 linhas → 20 no total

# replace → cada execução SOBRESCREVE tudo
#           ideal para tabelas de referência (lista de moedas disponíveis)

# merge   → upsert por chave primária
#           ideal para entidades que mudam (ex: perfil de usuário)
```

Para cotações históricas, `append` é a escolha certa — queremos guardar cada snapshot no tempo.

---

## Bloco 3 — MinIO como Data Lake (15 min)

### 3.1 — O que é um Data Lake e por que MinIO? (5 min)

**Diagrama da camada raw:**

```
MinIO — bucket: currency-raw
└── latest/
    └── latest_rates/
        ├── <load_id_1>/
        │   └── 0000.parquet    ← execução das 14h00
        ├── <load_id_2>/
        │   └── 0000.parquet    ← execução das 15h00
        └── <load_id_3>/
            └── 0000.parquet    ← execução das 16h00
```

**MinIO = S3 open-source.** A mesma API que a AWS S3 — se amanhã você quiser subir para produção na AWS, só muda a URL e as credenciais. O código não muda.

**Por que Parquet e não CSV?**
- Colunar — lê só as colunas que precisa, muito mais rápido em queries analíticas
- Tipado — `rate` é `float64`, não `"0.17823"` como string
- Comprimido — Parquet com snappy é ~5x menor que CSV

### 3.2 — Construindo o `pipeline.py` (10 min)

**Passo 1 — pipeline com destino local (para testar sem MinIO):**

```python
import dlt
from ingestion.source import freecurrency_source

pipeline = dlt.pipeline(
    pipeline_name="freecurrency_pipeline",
    destination="filesystem",   # salva em disco local
    dataset_name="latest",
)

source = freecurrency_source(api_key="sua_key")
load_info = pipeline.run(source, loader_file_format="parquet")
print(load_info)
```

Rodar e mostrar os arquivos Parquet criados na pasta `_storage/`. Abrir um com pandas:

```python
import pandas as pd
df = pd.read_parquet("_storage/freecurrency_pipeline/latest/latest_rates/")
print(df)
```

**Passo 2 — trocar destino para MinIO:**

```python
import os
import dlt
from dlt.destinations import filesystem
from ingestion.source import freecurrency_source

def build_pipeline() -> dlt.Pipeline:
    destination = filesystem(
        bucket_url=os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"],
        credentials={
            "aws_access_key_id":     os.environ["DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID"],
            "aws_secret_access_key": os.environ["DESTINATION__FILESYSTEM__CREDENTIALS__AWS_SECRET_ACCESS_KEY"],
            "endpoint_url":          os.environ["DESTINATION__FILESYSTEM__CREDENTIALS__ENDPOINT_URL"],
        },
    )

    return dlt.pipeline(
        pipeline_name="freecurrency_pipeline",
        destination=destination,
        dataset_name="latest",
    )
```

**Destacar:** a única mudança foi o `destination` — trocamos `"filesystem"` local por um `filesystem()` configurado com as credenciais do MinIO. O `source.py` não mudou nada.

**Passo 3 — função `run_pipeline()` com retorno de métricas:**

```python
def run_pipeline() -> dict:
    pipeline = build_pipeline()
    source = freecurrency_source(api_key=os.environ["SOURCES__FREECURRENCY__API_KEY"])

    load_info = pipeline.run(source, loader_file_format="parquet")

    return {
        "pipeline_name": pipeline.pipeline_name,
        "load_id": load_info.load_id,
    }
```

**Por que retornar um dict?** Porque essa função vai ser chamada pelo Airflow, e o retorno vai para o XCom — o mecanismo de comunicação entre tasks.

Mostrar no console do MinIO o bucket `currency-raw` com os arquivos Parquet criados.

---

## Bloco 4 — Orquestração com Airflow (25 min)

### 4.1 — O que é orquestração e por que precisamos? (5 min)

**Sem orquestração:**

```bash
# Você configura um cron no servidor
0 * * * * python /app/ingestion/pipeline.py >> /var/log/currency.log 2>&1
```

Perguntas que o cron não responde:
- Se falhar às 14h, o que acontece? Tenta de novo?
- Quantas vezes tentou hoje?
- Quanto tempo cada execução levou?
- Teve alguma execução que demorou 10x mais que o normal?
- Deu erro há 3 dias e ninguém foi avisado?

**Com Airflow:** tudo isso vira interface visual + alertas + histórico permanente.

**Conceitos fundamentais — só os essenciais:**

| Conceito | O que é | Exemplo |
|---|---|---|
| DAG | o fluxo completo | "pipeline de cotações" |
| Task | uma unidade de trabalho | "rodar a pipeline dlt" |
| Run | uma execução do DAG | "run das 14h00 de hoje" |
| Schedule | frequência | `"0 * * * *"` — toda hora no minuto 0 |

### 4.2 — Anatomia de uma DAG simples (8 min)

```python
# versão simplificada para a aula — depois veremos a versão real
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

with DAG(
    dag_id="freecurrency_hourly_ingestion",
    schedule="0 * * * *",          # cron: todo hora, minuto 0
    start_date=datetime(2025, 1, 1),
    catchup=False,                  # não reprocessa datas passadas
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
    }
) as dag:

    def executar_pipeline():
        from ingestion.pipeline import run_pipeline
        return run_pipeline()   # o retorno vai para o XCom

    PythonOperator(
        task_id="run_dlt_pipeline",
        python_callable=executar_pipeline,
    )
```

**Perguntas para engajar:**
- Por que `catchup=False`? Se deixarmos `True` e o `start_date` for 6 meses atrás, o Airflow tenta rodar 4.380 vezes de uma vez.
- O que é `retries=3`? Tenta mais 3 vezes se falhar. Com `retry_delay=timedelta(minutes=5)`, espera 5 minutos entre cada tentativa.

### 4.3 — A versão moderna: `@dag` e `@task` decorators (12 min)

A versão do projeto usa os decorators do Airflow 2 — mais limpa e Pythônica.

```python
# dags/currency_ingestion_dag.py — versão real do projeto
from __future__ import annotations
import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": False,
    "email_on_failure": False,
    "email_on_retry": False,
}

@dag(
    dag_id="freecurrency_hourly_ingestion",
    description="Ingestão horária das cotações FreeCurrency API → MinIO (Parquet).",
    schedule="0 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,              # ← nunca roda mais de uma instância simultânea
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "currency", "dlt", "minio"],
)
def currency_ingestion_dag() -> None:

    @task(task_id="run_dlt_pipeline")
    def run_dlt_pipeline() -> dict:
        from ingestion.pipeline import run_pipeline
        result = run_pipeline()
        logger.info("Pipeline finalizado: %s", result)
        return result   # vira XCom automaticamente

    run_dlt_pipeline()

currency_ingestion_dag()   # ← instancia a DAG — sem isso o Airflow não a enxerga
```

**Pontos a destacar linha por linha:**
- `@dag` substitui o `with DAG(...)` — mais legível
- `@task` substitui `PythonOperator` — o retorno da função vira XCom automaticamente
- `max_active_runs=1` — proteção contra sobreposição: se uma execução das 14h ainda estiver rodando quando as 15h chegar, a das 15h espera
- `from ingestion.pipeline import run_pipeline` **dentro** da task — garante que o import é resolvido no contexto do worker, não no parse da DAG
- `currency_ingestion_dag()` no final — o Airflow escaneia o arquivo e precisa encontrar a DAG instanciada

**Mostrar no Airflow UI:**
1. Graph view — visualização do fluxo
2. Trigger manual (`Trigger DAG w/ config`)
3. Acompanhar os logs em tempo real
4. Ver o XCom após a execução com o `load_id` retornado

---

## Bloco 5 — Integração Final e Leitura dos Dados (15 min)

### 5.1 — Demonstração end-to-end ao vivo (8 min)

Sequência ao vivo:

1. Airflow UI (`localhost:8080`) — ativar a DAG `freecurrency_hourly_ingestion`
2. Disparar manualmente
3. Acompanhar o log da task `run_dlt_pipeline`
4. MinIO console (`localhost:9001`) — mostrar os arquivos Parquet em `currency-raw/latest/latest_rates/`
5. Ler com pandas e confirmar os dados:

```python
import pandas as pd

df = pd.read_parquet(
    "s3://currency-raw/latest/latest_rates/",
    storage_options={
        "endpoint_url": "http://localhost:9000",
        "key": "minioadmin",
        "secret": "minioadmin",
    }
)

print(df.shape)           # (10, 4) — 10 moedas, 4 colunas
print(df)
print(df.dtypes)          # rate: float64, extracted_at: object
```

### 5.2 — Como o dlt gerencia segredos (3 min)

**Mostrar o `.env.example`:**

```bash
FREECURRENCY_API_KEY=your_api_key_here
MINIO_ACCESS_KEY=your_minio_user
MINIO_SECRET_KEY=your_minio_password_min_8_chars
MINIO_ENDPOINT_URL=http://minio:9000
MINIO_BUCKET_URL=s3://currency-raw
```

**Como o docker-compose repassa para o dlt:**

```yaml
# docker-compose.yml — trecho relevante
environment:
    SOURCES__FREECURRENCY__API_KEY: ${FREECURRENCY_API_KEY}     # ← convenção dlt
    DESTINATION__FILESYSTEM__BUCKET_URL: ${MINIO_BUCKET_URL}
    DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID: ${MINIO_ACCESS_KEY}
```

**Regra do dlt:** variáveis de ambiente com o prefixo `SOURCES__<SOURCE_NAME>__` são lidas automaticamente como segredos do source. Variáveis com `DESTINATION__<DESTINO>__CREDENTIALS__` configuram o destino. Zero código para gerenciar isso.

### 5.3 — Mapa do que construímos e próximos passos (4 min)

```
O QUE CONSTRUÍMOS HOJE:
──────────────────────────────────────────────────────────────────
FreeCurrency API
    → requests (HTTP client)
        → dlt resource (normaliza e tipifica)
            → dlt pipeline (carrega em Parquet)
                → MinIO / bucket currency-raw (data lake)
                    → Airflow DAG (agenda, retry, monitora)
──────────────────────────────────────────────────────────────────

PRÓXIMOS PASSOS NATURAIS:
┌──────────────────────────────────────────────────────────────────┐
│  Endpoint /historical  → buscar cotações por data específica     │
│  Camada trusted        → dbt para limpeza e transformações SQL   │
│  Camada refined        → médias diárias/semanais por moeda       │
│  Qualidade de dados    → Great Expectations ou Soda Core         │
│  Visualização          → DuckDB + Evidence / Metabase            │
│  Produção              → MinIO → S3, Airflow → MWAA (AWS)        │
└──────────────────────────────────────────────────────────────────┘
```

---

## Referências para os Alunos

| Recurso | Link |
|---|---|
| FreeCurrency API docs | `freecurrencyapi.com/docs` |
| dlt — filesystem destination | `dlthub.com/docs/dlt-ecosystem/destinations/filesystem` |
| dlt — secrets e config | `dlthub.com/docs/general-usage/credentials` |
| Airflow — TaskFlow API (`@dag`, `@task`) | `airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html` |
| MinIO Python SDK | `min.io/docs/minio/linux/developers/python` |

---

## Dicas de Condução

- **Construir o código ao vivo** — não mostrar o arquivo final de cara. Começar do zero em cada bloco e só revelar o arquivo do projeto no final para comparar
- **O `.env` é o ponto de atrito mais comum** — dedicar 2 minutos extras para garantir que todos conseguiram preencher antes de subir o docker-compose
- **Deixar o terminal do MinIO e do Airflow abertos em abas** — toda vez que rodar algo, abrir e mostrar o efeito visualmente
- **Erros de import no Airflow são os mais frequentes** — se acontecer ao vivo, é uma ótima oportunidade para explicar `PYTHONPATH` e por que o import fica dentro da task
- **Checkpoint obrigatório antes de cada bloco:** "conseguiram rodar? o que apareceu?"