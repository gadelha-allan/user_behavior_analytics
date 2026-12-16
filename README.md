# User Analytics Pipeline

[![CI](https://github.com/gadelha-allan/user_behavior_analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/gadelha-allan/user_behavior_analytics/actions/workflows/ci.yml)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Pipeline de dados local que combina **Apache Airflow**, **Spark**, **DuckDB** e **MinIO** para cruzar o histórico de compras dos clientes com suas avaliações de filmes, gerando métricas de comportamento e um dashboard interativo em Quarto/Plotly.

![DAG verde no Airflow](docs/images/airflow-grid.png)

## Sumário

- [Visão Geral](#visão-geral)
- [Dados](#dados)
- [Arquitetura](#arquitetura)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Pré-requisitos](#pré-requisitos)
- [Como Executar](#como-executar)
- [Layout do data lake e idempotência](#layout-do-data-lake-e-idempotência)
- [Descrição das Tasks da DAG](#descrição-das-tasks-da-dag)
- [Classificador de sentimento](#classificador-de-sentimento)
- [Dashboard](#dashboard)
- [Testes](#testes)
- [Stack Tecnológica](#stack-tecnológica)

## Visão Geral

O projeto orquestra, via uma DAG diária do Airflow (`user_analytics_dag`), um fluxo que:

1. Provisiona um bucket em um data lake compatível com S3 (MinIO);
2. Ingere dados de duas fontes — um CSV de reviews de filmes e uma tabela PostgreSQL de compras — na camada *raw* do bucket;
3. Treina um classificador de sentimento com Spark ML no dataset IMDB e o usa para classificar cada review como positiva ou negativa;
4. Cruza compras e reviews com DuckDB para calcular, por cliente, o valor total gasto, o número de reviews positivas e o total de reviews;
5. Valida a qualidade dos dados gerados;
6. Renderiza um dashboard HTML (Quarto + Plotly) com o resultado.

## Dados

Nenhum dataset é versionado: o serviço `data-prep` do compose baixa os arquivos na primeira subida (cerca de 60 MB) e os guarda no volume `pipeline-data` (`scripts/prepare_data.py`).

| Dataset | Origem | Uso |
|---|---|---|
| Online Retail | [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/352/online+retail) | ~540 mil compras de um e-commerce do Reino Unido (dez/2010 a dez/2011), carregadas em `retail.user_purchase` no Postgres de origem |
| IMDB Large Movie Review | [Maas et al., 2011](https://ai.stanford.edu/~amaas/data/sentiment/) (via Hugging Face) | 25 mil reviews rotuladas para treino e 25 mil para teste do classificador |
| `movie_review.csv` | Gerado a partir do split de teste do IMDB | ~13 mil reviews dos clientes: cada um dos ~4,4 mil clientes recebe de 1 a 5 reviews sorteadas com semente fixa |

> O dataset de compras não tem reviews, então o vínculo cliente → review é sintético. O texto das reviews e o volume de compras são reais.

## Arquitetura

```mermaid
flowchart LR
    A[create_s3_bucket] --> B[movie_review_to_s3]
    A --> C[user_purchase_to_s3]
    A --> T[train_sentiment_model]
    B --> D[movie_classifier]
    T --> D
    D --> G[get_user_behaviour_metric]
    C --> G
    G --> H[check_data_quality]
    H --> I[generate_dashboard]
```

Serviços orquestrados pelo `docker-compose.yml`:

| Serviço | Imagem | Porta | Função |
|---|---|---|---|
| `airflow-db` | postgres:16 | — | Banco de metadados do Airflow |
| `source-db` | postgres:16 | 5433 | Banco de origem com as compras (`retail.user_purchase`), populado automaticamente na primeira subida |
| `minio` | pgsty/minio | 9000 / 9001 | Data lake compatível com S3 (API / Console) |
| `airflow-apiserver` | build local (`Dockerfile`) | 8080 | Interface web, API REST e Execution API do Airflow 3 |
| `airflow-scheduler` | build local (`Dockerfile`) | — | Agendador das DAGs |
| `airflow-dag-processor` | build local (`Dockerfile`) | — | Faz o parse dos arquivos de DAG (processo separado no Airflow 3) |
| `airflow-init` | build local (`Dockerfile`) | — | Inicialização do banco e do usuário do Airflow |
| `data-prep` | build local (`Dockerfile`) | — | Baixa e prepara os datasets no volume `pipeline-data` |

## Estrutura do Projeto

```
.
├── Dockerfile                      # Imagem do Airflow + Java (Spark) + Quarto CLI
├── docker-compose.yml              # Orquestra Postgres, MinIO e os serviços do Airflow
├── Makefile                        # Atalhos: up, down, clean, dashboard, ci
├── requirements.txt                # Dependências Python da imagem do Airflow
├── .env.example                    # Credenciais de desenvolvimento (copiado para .env)
├── pyproject.toml                  # Configuração do pytest e do Ruff
├── requirements-dev.txt            # Dependências de lint e testes
├── tests/                          # Testes de métricas, qualidade e DagBag (+ fixtures)
├── .github/workflows/ci.yml        # CI: Ruff + pytest
├── docs/images/                    # Prints do Airflow e do dashboard
├── docker/source-db/initdb/        # Script que cria e popula retail.user_purchase
├── scripts/prepare_data.py         # Download e preparo dos datasets (serviço data-prep)
└── dags/
    ├── user_analytics_dag.py           # DAG principal (TaskFlow API)
    ├── user_analytics/storage.py       # Configuração do data lake lida do ambiente
    ├── user_analytics/metrics.py       # SQL de métricas e checagem de qualidade (DuckDB)
    ├── jobs/train_sentiment_model.py   # Treino e avaliação do classificador (Spark ML)
    ├── jobs/classify_reviews.py        # Classificação das reviews dos clientes (Spark ML)
    ├── user_analytics/spark.py         # SparkSession configurada para o MinIO (S3A)
    └── dashboard.qmd                   # Definição do dashboard (Quarto)
```

## Pré-requisitos

- Docker e Docker Compose
- `make` (opcional, mas recomendado — usado pelos atalhos do projeto)
- Recursos livres suficientes para rodar Postgres, MinIO, Airflow (api-server, scheduler e dag-processor) e Spark simultaneamente via Docker (recomenda-se ao menos 4 GB de RAM disponíveis)

## Como Executar

### 1. Subir o ambiente

```bash
make up
# equivale a: docker compose up -d --build
```

Na primeira execução, o `make up` copia `.env.example` para `.env`. É nesse arquivo que ficam todas as credenciais (bancos, MinIO, usuário do Airflow); o `.env` não é versionado. O `docker-compose.yml`, a DAG, o job Spark e o dashboard leem os valores de lá; o código usa as variáveis `S3_*` por meio de `dags/user_analytics/storage.py`.

Builda a imagem do Airflow (Java, Quarto CLI e dependências do `requirements.txt`) e sobe os dois Postgres (metadados e origem), MinIO, api-server, scheduler e dag-processor.

### 2. Acessar as interfaces

| Interface | URL | Usuário | Senha |
|---|---|---|---|
| Airflow | http://localhost:8080 | `airflow` | `airflow` |
| Console MinIO | http://localhost:9001 | `minioadmin` | `minioadmin` |

> Os valores acima são os padrões do `.env.example`, adequados apenas para desenvolvimento local. Para trocá-los, edite o `.env` antes do `make up`. Se as portas 9000/9001 ou 5433 já estiverem em uso, ajuste `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` e `SOURCE_DB_PORT` no mesmo arquivo.

### 3. Conexões, banco de origem e execução

Nada disso exige passo manual:

- As conexões `aws_default` (MinIO) e `postgres_default` (banco de origem) são definidas pelas variáveis de ambiente `AIRFLOW_CONN_AWS_DEFAULT` e `AIRFLOW_CONN_POSTGRES_DEFAULT` no `docker-compose.yml`.
- A tabela `retail.user_purchase` é criada e populada pelo script `docker/source-db/initdb/01_user_purchase.sql`, executado pelo `docker-entrypoint-initdb.d` do Postgres de origem na primeira subida.
- A DAG nasce ativa (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False`), então o scheduler dispara a execução do último intervalo assim que sobe.

### 4. Acompanhar a DAG

Abra http://localhost:8080, entre com `airflow` / `airflow` e acompanhe a `user_analytics_dag` no grid. Para disparar uma nova execução:

```bash
docker compose exec airflow-scheduler airflow dags trigger user_analytics_dag
```

### 5. Encerrar o ambiente

```bash
make down    # para os containers e mantém os datasets baixados
make clean   # remove também o volume pipeline-data (próximo make up baixa de novo)
```

> Os bancos e o MinIO não têm volume persistente: a cada subida o Postgres de origem é recarregado e o data lake recomeça vazio.

## Layout do data lake e idempotência

Cada execução grava numa partição própria, identificada pela data lógica (`{{ ds }}`) do Airflow. No Airflow 3 uma execução disparada manualmente pode não ter data lógica; nesse caso a partição usa a data em que ela rodou (`run_after`). A regra fica no template `RUN_DATE` da DAG:

```
s3://user-analytics/
├── raw/user_purchase/dt=AAAA-MM-DD/user_purchase.csv          # snapshot do Postgres de origem
├── raw/movie_review/dt=AAAA-MM-DD/movie_review.csv
├── clean/movie_review/dt=AAAA-MM-DD/*.parquet                 # reviews classificadas
├── analytics/behaviour_metrics/dt=AAAA-MM-DD/behaviour_metrics.csv
├── dashboard/dt=AAAA-MM-DD/dashboard.html
└── models/sentiment_lr/                                       # modelo (compartilhado entre execuções)
```

Reexecutar uma data sobrescreve apenas a partição dela, então a DAG é idempotente e aceita backfill:

```bash
docker compose exec airflow-scheduler \
  airflow backfill create --dag-id user_analytics_dag \
    --from-date 2026-12-01 --to-date 2026-12-03
```

## Descrição das Tasks da DAG

A DAG usa a TaskFlow API do Airflow 3 (`airflow.sdk`): as etapas em Python e os jobs Spark são funções decoradas com `@task` e `@task.bash`, e as transferências para o data lake usam os operators do provider Amazon.

| Task | Implementação | O que faz |
|---|---|---|
| `create_s3_bucket` | `S3CreateBucketOperator` | Cria o bucket `user-analytics` no MinIO |
| `movie_review_to_s3` | `LocalFilesystemToS3Operator` | Envia o `movie_review.csv` do volume de dados para `raw/movie_review/dt=AAAA-MM-DD/` |
| `user_purchase_to_s3` | `SqlToS3Operator` | Extrai `retail.user_purchase` do Postgres e grava em `raw/user_purchase/dt=AAAA-MM-DD/` |
| `train_sentiment_model` | `@task.bash` | Treina o classificador de sentimento (Spark ML) no IMDB e salva modelo e métricas em `models/`; pula se o modelo já existir |
| `movie_classifier` | `@task.bash` | Aplica o modelo às reviews dos clientes e grava `cid`, `positive_review` e `positive_probability` em Parquet em `clean/movie_review/dt=AAAA-MM-DD/` |
| `get_user_behaviour_metric` | `@task` | Usa DuckDB para unir compras e reviews, calcula métricas por cliente em `analytics/behaviour_metrics/dt=AAAA-MM-DD/` e devolve o caminho via XCom |
| `check_data_quality` | `@task` | Recebe o caminho por XCom e garante que as métricas da partição não estão vazias nem têm `customer_id` nulo; devolve o número de clientes |
| `generate_dashboard` | `@task` | Renderiza `dashboard.qmd` com Quarto e publica o HTML no MinIO |

**Métricas calculadas por cliente:**
- `amount_spent` — soma de `quantity × unit_price`
- `num_positive_reviews` — contagem de reviews classificadas como positivas
- `num_reviews` — total de reviews do cliente

## Classificador de sentimento

O job `train_sentiment_model.py` monta um `Pipeline` do Spark ML:

```
RegexTokenizer -> StopWordsRemover -> HashingTF (65.536 features) -> IDF -> LogisticRegression
```

Ele é treinado nas 25 mil reviews do split de treino do IMDB e avaliado nas 25 mil do split de teste:

| Métrica (split de teste) | Valor |
|---|---|
| Acurácia | 0,848 |
| F1 | 0,848 |
| ROC AUC | 0,919 |

O modelo fica em `s3://user-analytics/models/sentiment_lr` e as métricas em `models/sentiment_lr_metrics/`, além de aparecerem no log da task. O treino leva cerca de 2 minutos e só roda quando o modelo ainda não existe; para refazê-lo:

```bash
docker compose exec -e PYTHONPATH=/opt/airflow/dags airflow-scheduler \
  python /opt/airflow/dags/jobs/train_sentiment_model.py --force
```

## Dashboard

A task `generate_dashboard` renderiza o `dashboard.qmd` (Quarto + Plotly) numa pasta temporária e publica o HTML em `s3://user-analytics/dashboard/dt=AAAA-MM-DD/dashboard.html`. Ele mostra o resumo da partição, os 20 clientes que mais gastaram (coloridos pela fração de reviews positivas) e a mediana do gasto por faixa de reviews positivas.

![Dashboard gerado pela DAG](docs/images/dashboard.png)

Como o vínculo entre clientes e reviews é sintético (sorteado), o esperado é que o gasto não varie com o sentimento das reviews, e é isso que o último gráfico mostra: as medianas ficam entre £600 e £700 em todas as faixas.

Para baixar o HTML:

```bash
make dashboard                   # execução mais recente, salva ./dashboard.html
make dashboard DS=2026-12-10     # execução de uma data específica
```

## Testes

```bash
make ci
# instala requirements-dev.txt e roda: ruff check, ruff format --check e pytest
```

| Arquivo | O que cobre |
|---|---|
| `tests/test_metrics.py` | Roda a SQL de métricas (`dags/user_analytics/metrics.py`) no DuckDB contra as fixtures de `tests/fixtures/` e compara com o resultado calculado à mão (cancelamentos, compras sem cliente, clientes sem review e o caso que multiplicaria o valor gasto se o join viesse antes da agregação) |
| `tests/test_quality.py` | Checagem de qualidade: arquivo válido, arquivo vazio, só com cabeçalho e com `customer_id` nulo |
| `tests/test_dag.py` | DagBag: a DAG carrega sem erros, `catchup=False`, `max_active_runs=1`, as dependências entre as tasks, a passagem do caminho das métricas por XCom e a data da partição com e sem `logical_date`. Precisa do Airflow instalado; localmente é pulado se ele não existir |

O workflow `.github/workflows/ci.yml` roda os mesmos passos em todo push na `main` e em todo pull request, com o Airflow 3.4 instalado pelas constraints oficiais, então o teste do DagBag sempre roda no CI.

## Stack Tecnológica

| Camada | Tecnologia |
|---|---|
| Orquestração | Apache Airflow 3.4 (TaskFlow API, LocalExecutor, Python 3.11) |
| Data lake | MinIO (compatível com S3) |
| Banco relacional | PostgreSQL 16 |
| Processamento distribuído e ML | PySpark 3.5 (Spark ML) |
| Transformação analítica | DuckDB 2.0 |
| Qualidade de dados | DuckDB (SQL) |
| Visualização | Quarto CLI 1.11 + Plotly Express |
| Testes e CI | Pytest, Ruff, GitHub Actions |
| Containerização | Docker / Docker Compose |
