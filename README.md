# User Analytics Pipeline

![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.7.2-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Pipeline de dados local que combina **Apache Airflow**, **Spark**, **DuckDB** e **MinIO** para cruzar o histórico de compras dos clientes com suas avaliações de filmes, gerando métricas de comportamento e um dashboard interativo em Quarto/Plotly.

## Sumário

- [Visão Geral](#visão-geral)
- [Arquitetura](#arquitetura)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Pré-requisitos](#pré-requisitos)
- [Como Executar](#como-executar)
- [Descrição das Tasks da DAG](#descrição-das-tasks-da-dag)
- [Dashboard](#dashboard)
- [Testes](#testes)
- [Stack Tecnológica](#stack-tecnológica)

## Visão Geral

O projeto orquestra, via uma DAG diária do Airflow (`user_analytics_dag`), um fluxo que:

1. Provisiona um bucket em um data lake compatível com S3 (MinIO);
2. Ingere dados de duas fontes — um CSV local de reviews de filmes e uma tabela PostgreSQL de compras — na camada *raw* do bucket;
3. Classifica cada review como positiva ou negativa através de um job PySpark;
4. Cruza compras e reviews com DuckDB para calcular, por cliente, o valor total gasto, o número de reviews positivas e o total de reviews;
5. Valida a qualidade dos dados gerados;
6. Renderiza um dashboard HTML (Quarto + Plotly) com o resultado.

## Arquitetura

```mermaid
flowchart LR
    A[create_s3_bucket] --> B[movie_review_to_s3]
    A --> C[user_purchase_to_s3]
    B --> D[movie_classifier]
    D --> E[get_movie_review_to_warehouse]
    C --> F[get_user_purchase_to_warehouse]
    E --> G[get_user_behaviour_metric]
    F --> G
    G --> H[check_data_quality]
    H --> I[generate_dashboard]
```

Serviços orquestrados pelo `docker-compose.yml`:

| Serviço | Imagem | Porta | Função |
|---|---|---|---|
| `postgres` | postgres:13 | 5432 | Metadados do Airflow (também usado como origem dos dados de compra) |
| `minio` | minio/minio | 9000 / 9001 | Data lake compatível com S3 (API / Console) |
| `airflow-webserver` | build local (`Dockerfile`) | 8080 | Interface web do Airflow |
| `airflow-scheduler` | build local (`Dockerfile`) | — | Agendador das DAGs |
| `airflow-init` | build local (`Dockerfile`) | — | Inicialização do banco e do usuário do Airflow |

## Estrutura do Projeto

```
.
├── Dockerfile                      # Imagem do Airflow + Java (Spark) + Quarto CLI
├── docker-compose.yml              # Orquestra Postgres, MinIO e os serviços do Airflow
├── Makefile                        # Atalhos: up, down, ci
├── requirements.txt                # Dependências Python da imagem do Airflow
├── test_dag.py                     # Testes (pytest) de integridade da DAG
└── dags/
    ├── user_analytics_dag.py           # Definição da DAG principal
    ├── random_text_classification.py   # Job PySpark de classificação (mock)
    ├── movie_review.csv                # Dados de exemplo: reviews de filmes
    ├── user_purchase.csv               # Dados de exemplo: compras dos clientes
    └── dashboard.qmd                   # Definição do dashboard (Quarto)
```

## Pré-requisitos

- Docker e Docker Compose
- `make` (opcional, mas recomendado — usado pelos atalhos do projeto)
- Recursos livres suficientes para rodar Postgres, MinIO, Airflow (webserver + scheduler) e Spark simultaneamente via Docker (recomenda-se ao menos 4 GB de RAM disponíveis)

## Como Executar

### 1. Subir o ambiente

```bash
make up
# equivale a: docker-compose up -d --build
```

Builda a imagem do Airflow (Java, Quarto CLI e dependências do `requirements.txt`) e sobe Postgres, MinIO, webserver e scheduler.

### 2. Acessar as interfaces

| Interface | URL | Usuário | Senha |
|---|---|---|---|
| Airflow | http://localhost:8080 | `airflow` | `airflow` |
| Console MinIO | http://localhost:9001 | `minioadmin` | `minioadmin` |

> Credenciais fixas no `docker-compose.yml`, adequadas apenas para desenvolvimento local.

### 3. Configurar as conexões do Airflow

A DAG depende de duas conexões que não são criadas automaticamente:

```bash
# Conexão com o MinIO (usada pelos operadores S3)
docker-compose exec airflow-webserver airflow connections add 'aws_default' \
  --conn-type 'aws' \
  --conn-login 'minioadmin' \
  --conn-password 'minioadmin' \
  --conn-extra '{"endpoint_url": "http://minio:9000"}'

# Conexão com o Postgres de origem dos dados de compra
docker-compose exec airflow-webserver airflow connections add 'postgres_default' \
  --conn-type 'postgres' \
  --conn-host 'postgres' \
  --conn-schema 'airflow' \
  --conn-login 'airflow' \
  --conn-password 'airflow' \
  --conn-port 5432
```

> A task `user_purchase_to_s3` espera encontrar a tabela `retail.user_purchase`. Como o `docker-compose.yml` só provisiona o Postgres de metadados do Airflow, ela precisa ser criada manualmente, por exemplo:
> ```sql
> CREATE SCHEMA IF NOT EXISTS retail;
>
> CREATE TABLE retail.user_purchase (
>     invoice_number VARCHAR,
>     stock_code     VARCHAR,
>     detail         VARCHAR,
>     quantity       INTEGER,
>     invoice_date   DATE,
>     unit_price     NUMERIC,
>     customer_id    INTEGER,
>     country        VARCHAR
> );
>
> INSERT INTO retail.user_purchase VALUES
>     ('INV001', 'STK1', 'Product A', 2, '2023-10-01', 15.50, 1, 'Brazil'),
>     ('INV002', 'STK2', 'Product B', 1, '2023-10-02', 25.00, 2, 'USA'),
>     ('INV003', 'STK3', 'Product C', 4, '2023-10-03', 10.00, 3, 'Canada'),
>     ('INV004', 'STK1', 'Product A', 1, '2023-10-04', 15.50, 1, 'Brazil');
> ```

### 4. Ativar e disparar a DAG

```bash
docker-compose exec airflow-webserver airflow dags unpause user_analytics_dag
docker-compose exec airflow-webserver airflow dags trigger user_analytics_dag
```

Ou, pela UI: ative o toggle da DAG `user_analytics_dag` e clique em **Trigger DAG**.

### 5. Encerrar o ambiente

```bash
make down
# equivale a: docker-compose down -v
```

> ⚠️ O `-v` remove os volumes — os dados do Postgres e do MinIO são apagados.

## Descrição das Tasks da DAG

| Task | Operador | O que faz |
|---|---|---|
| `create_s3_bucket` | `S3CreateBucketOperator` | Cria o bucket `user-analytics` no MinIO |
| `movie_review_to_s3` | `LocalFilesystemToS3Operator` | Envia `movie_review.csv` para `raw/movie_review.csv` |
| `user_purchase_to_s3` | `SqlToS3Operator` | Extrai `retail.user_purchase` do Postgres e grava em `raw/user_purchase/user_purchase.csv` |
| `movie_classifier` | `BashOperator` | Roda `random_text_classification.py` (PySpark), classificando cada review e gravando Parquet em `clean_movie_review/` |
| `get_movie_review_to_warehouse` | `PythonOperator` | *(placeholder)* Simula o download da pasta `clean/movie_review` do MinIO para o ambiente local |
| `get_user_purchase_to_warehouse` | `PythonOperator` | *(placeholder)* Simula o download da pasta `raw/user_purchase` do MinIO para o ambiente local |
| `get_user_behaviour_metric` | `PythonOperator` | Usa DuckDB para unir compras e reviews e calcular métricas por cliente em `behaviour_metrics.csv` |
| `check_data_quality` | `PythonOperator` | Garante que `behaviour_metrics.csv` não está vazio e sem `customer_id` nulo |
| `generate_dashboard` | `BashOperator` | Renderiza `dashboard.qmd` com Quarto |

**Métricas calculadas por cliente:**
- `amount_spent` — soma de `quantity × unit_price`
- `num_positive_reviews` — contagem de reviews classificadas como positivas
- `num_reviews` — total de reviews do cliente

## Dashboard

`dashboard.qmd` lê `behaviour_metrics.csv` e gera um gráfico de barras (Plotly) do valor total gasto por cliente, colorido pelo número de reviews positivas. Após a execução da DAG, o HTML é gerado em `dags/dashboard.html`.

## Testes

```bash
make ci
# equivale a: pip install pytest && pytest test_dag.py
```

`test_dag.py` verifica que a DAG carrega sem erros de importação, que o `dag_id` é `user_analytics_dag`, que `catchup=False` e que `max_active_runs=1`. O alvo `ci` só instala o `pytest`, então o `apache-airflow` precisa já estar disponível no ambiente onde os testes rodam.

## Stack Tecnológica

| Camada | Tecnologia |
|---|---|
| Orquestração | Apache Airflow 2.7.2 (LocalExecutor, Python 3.10) |
| Data lake | MinIO (compatível com S3) |
| Banco relacional | PostgreSQL 13 |
| Processamento distribuído | PySpark 3.4.1 |
| Transformação analítica | DuckDB |
| Qualidade de dados | Pandas |
| Visualização | Quarto CLI 1.3.450 + Plotly Express |
| Testes | Pytest |
| Containerização | Docker / Docker Compose |
