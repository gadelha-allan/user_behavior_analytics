FROM apache/airflow:3.4.1-python3.11

ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.11
ARG QUARTO_VERSION=1.11.9

USER root

# Java (para o Spark), wget e o Quarto CLI (que usa o `which` do debianutils).
# A base do Airflow 3 (Docker Hardened Images) traz as CAs só como bundle PEM,
# e o keystore Java gerado pelo ca-certificates-java fica vazio. O p11-kit
# exporta o bundle para o formato do Java, para o Spark baixar o hadoop-aws do
# Maven Central via HTTPS.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jre-headless ca-certificates-java p11-kit p11-kit-modules wget procps \
        debianutils && \
    ln -sf /usr/bin/which.debianutils /usr/bin/which && \
    trust extract --format=java-cacerts --filter=ca-anchors --purpose=server-auth \
        --overwrite /etc/ssl/certs/java/cacerts && \
    mkdir -p /usr/local/man && \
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
