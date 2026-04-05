# Imagem base oficial do Airflow com Python 3.11
FROM apache/airflow:2.9.1-python3.11

# Instala o uv — gerenciador de pacotes rápido que substitui o pip
# A versão é fixada para garantir reprodutibilidade
COPY --from=ghcr.io/astral-sh/uv:0.9.0 /uv /usr/local/bin/uv

# Copia os arquivos de definição de dependências
# O uv.lock garante que todo mundo instala exatamente as mesmas versões
COPY pyproject.toml uv.lock /opt/airflow/

# Instala as dependências usando o lockfile
# --no-install-project: instala só as deps, não o projeto em si
# --system: instala no Python do sistema (sem criar virtualenv)
RUN uv sync --frozen --no-install-project --system \
    --project /opt/airflow
