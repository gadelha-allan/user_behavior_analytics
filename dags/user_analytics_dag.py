"""Cruza compras e reviews de clientes e gera métricas de comportamento.

DAG escrita com a TaskFlow API do Airflow 3 (``airflow.sdk``): as etapas em
Python e os jobs Spark são funções decoradas com ``@task`` / ``@task.bash``,
e as transferências para o data lake usam os operators do provider Amazon.
Toda saída é gravada na partição ``dt=<data>`` da execução (ver RUN_DATE), o
que deixa a DAG idempotente e permite backfill.
"""

import os
import shutil
import subprocess
import tempfile

import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
from airflow.sdk import dag, task

from user_analytics.metrics import check_metrics_quality, write_behaviour_metrics
from user_analytics.storage import duckdb_connection

BUCKET = "user-analytics"
LAKE = f"s3://{BUCKET}"
DAGS_FOLDER = os.path.dirname(os.path.abspath(__file__))
# Os jobs Spark importam o pacote user_analytics da pasta de DAGs
JOB_ENV = {"PYTHONPATH": DAGS_FOLDER}

# Data da partição: a data lógica da execução ({{ ds }}). No Airflow 3 uma
# execução disparada manualmente pode não ter data lógica; nesse caso vale a
# data em que ela foi agendada para rodar (run_after).
RUN_DATE = (
    "{{ (logical_date if logical_date is defined and logical_date else dag_run.run_after) | ds }}"
)


def partition(prefix: str, ds: str) -> str:
    """Caminho da partição de uma execução: ``<prefix>/dt=<ds>``."""
    return f"{prefix}/dt={ds}"


@dag(
    dag_id="user_analytics_dag",
    schedule="@daily",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "airflow", "retries": 1},
    description="Cruza compras e reviews de clientes e gera métricas de comportamento",
    tags=["spark", "duckdb", "quarto"],
)
def user_analytics_dag():
    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket", bucket_name=BUCKET, aws_conn_id="aws_default"
    )

    movie_review_to_s3 = LocalFilesystemToS3Operator(
        task_id="movie_review_to_s3",
        filename="/opt/airflow/data/movie_review.csv",
        dest_key=partition("raw/movie_review", RUN_DATE) + "/movie_review.csv",
        dest_bucket=BUCKET,
        aws_conn_id="aws_default",
        replace=True,
    )

    user_purchase_to_s3 = SqlToS3Operator(
        task_id="user_purchase_to_s3",
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        query="select * from retail.user_purchase",
        s3_bucket=BUCKET,
        s3_key=partition("raw/user_purchase", RUN_DATE) + "/user_purchase.csv",
        replace=True,
        df_kwargs={"index": False},
    )

    @task.bash(env=JOB_ENV, append_env=True)
    def train_sentiment_model() -> str:
        """Treina o classificador Spark ML no IMDB (pula se o modelo já existir)."""
        return f"python {DAGS_FOLDER}/jobs/train_sentiment_model.py"

    @task.bash(env=JOB_ENV, append_env=True)
    def movie_classifier() -> str:
        """Classifica as reviews dos clientes da partição com o modelo salvo."""
        return f"python {DAGS_FOLDER}/jobs/classify_reviews.py --ds {RUN_DATE}"

    @task
    def get_user_behaviour_metric(run_date: str) -> str:
        """Une compras e reviews no DuckDB e devolve o caminho das métricas (XCom)."""
        metrics_dir = partition("analytics/behaviour_metrics", run_date)
        output = f"{LAKE}/{metrics_dir}/behaviour_metrics.csv"
        write_behaviour_metrics(
            duckdb_connection(),
            purchases_path=f"{LAKE}/{partition('raw/user_purchase', run_date)}/user_purchase.csv",
            reviews_path=f"{LAKE}/{partition('clean/movie_review', run_date)}/*.parquet",
            output_path=output,
        )
        print(f"Métricas geradas pelo DuckDB e gravadas em {output}")
        return output

    @task
    def check_data_quality(metrics_path: str) -> int:
        """Barra a publicação se as métricas estiverem vazias ou com cliente nulo."""
        rows = check_metrics_quality(duckdb_connection(), metrics_path)
        print(f"Data quality aprovado: {rows} clientes com métricas válidas em {metrics_path}")
        return rows

    @task
    def generate_dashboard(run_date: str) -> str:
        """Renderiza o dashboard.qmd numa pasta temporária e publica o HTML no S3.

        A pasta dags/ é um bind mount somente leitura na prática (o usuário do
        container não é o dono dos arquivos no host), então o Quarto trabalha
        numa cópia do .qmd e o resultado vai para o data lake.
        """
        key = f"{partition('dashboard', run_date)}/dashboard.html"
        with tempfile.TemporaryDirectory() as workdir:
            shutil.copy(os.path.join(DAGS_FOLDER, "dashboard.qmd"), workdir)
            env = {**os.environ, "PYTHONPATH": DAGS_FOLDER, "DASHBOARD_DS": run_date}
            result = subprocess.run(
                ["quarto", "render", "dashboard.qmd"],
                cwd=workdir,
                env=env,
                capture_output=True,
                text=True,
            )
            print(result.stdout, result.stderr, sep="\n")
            result.check_returncode()
            S3Hook(aws_conn_id="aws_default").load_file(
                filename=os.path.join(workdir, "dashboard.html"),
                key=key,
                bucket_name=BUCKET,
                replace=True,
            )
        print(f"Dashboard publicado em {LAKE}/{key}")
        return f"{LAKE}/{key}"

    model = train_sentiment_model()
    classified = movie_classifier()
    metrics_path = get_user_behaviour_metric(RUN_DATE)

    create_s3_bucket >> [movie_review_to_s3, user_purchase_to_s3, model]
    [movie_review_to_s3, model] >> classified
    [classified, user_purchase_to_s3] >> metrics_path
    check_data_quality(metrics_path) >> generate_dashboard(RUN_DATE)


user_analytics_dag()
