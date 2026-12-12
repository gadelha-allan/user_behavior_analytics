FROM apache/airflow:2.11.0-python3.11

ARG AIRFLOW_VERSION=2.11.0
ARG PYTHON_VERSION=3.11
ARG QUARTO_VERSION=1.3.450

USER root

# Java (para o Spark), wget e o Quarto CLI
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless wget procps && \
    wget -q https://github.com/quarto-dev/quarto-cli/releases/download/v${QUARTO_VERSION}/quarto-${QUARTO_VERSION}-linux-amd64.deb && \
    dpkg -i quarto-${QUARTO_VERSION}-linux-amd64.deb && \
    rm quarto-${QUARTO_VERSION}-linux-amd64.deb && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

# Instala as dependências Python respeitando as constraints do Airflow, para
# não atualizar por acidente pacotes dos quais o próprio Airflow depende.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
