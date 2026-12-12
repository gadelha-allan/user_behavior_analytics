import os
import shutil
import subprocess
import tempfile
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.providers.amazon.aws.transfers.local_to_s3 import (
    LocalFilesystemToS3Operator,
)
from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
from user_analytics.storage import duckdb_connection

BUCKET = "user-analytics"
LAKE = f"s3://{BUCKET}"


def partition(prefix: str, ds: str) -> str:
    """Caminho da partição de uma execução: ``<prefix>/dt=<ds>``."""
    return f"{prefix}/dt={ds}"


def create_user_behaviour_metric(ds: str):
    con = duckdb_connection()
    purchases = f"{LAKE}/{partition('raw/user_purchase', ds)}/user_purchase.csv"
    reviews = f"{LAKE}/{partition('clean/movie_review', ds)}/*.parquet"
    output = f"{LAKE}/{partition('analytics/behaviour_metrics', ds)}/behaviour_metrics.csv"

    q = f"""
    COPY (
        WITH up AS (
          SELECT * FROM '{purchases}'
        ), 
        mr AS (
          SELECT * FROM '{reviews}'
        ) 
        SELECT 
          up.customer_id, 
          sum(up.quantity * up.unit_price) as amount_spent, 
          sum(CASE WHEN mr.positive_review THEN 1 ELSE 0 END) as num_positive_reviews, 
          count(mr.cid) as num_reviews 
        FROM up 
        JOIN mr ON up.customer_id = mr.cid 
        GROUP BY up.customer_id
    ) TO '{output}' (HEADER, DELIMITER ',');
    """
    con.execute(q)
    print(f"Métricas geradas pelo DuckDB e gravadas em {output}")


def check_data_quality(ds: str):
    con = duckdb_connection()
    file_path = f"{LAKE}/{partition('analytics/behaviour_metrics', ds)}/behaviour_metrics.csv"
    
    row_count = con.execute(f"SELECT count(*) FROM '{file_path}'").fetchone()[0]
    if row_count == 0:
        raise ValueError("Data Quality Falhou: O arquivo de métricas no S3 está vazio!")
        
    null_count = con.execute(f"SELECT count(*) FROM '{file_path}' WHERE customer_id IS NULL").fetchone()[0]
    if null_count > 0:
        raise ValueError(f"Data Quality Falhou: Foram encontrados {null_count} customer_ids nulos!")
        
    print("Data Quality Aprovado via SQL! Dados prontos para o Dashboard.")


DAGS_FOLDER = os.path.dirname(os.path.abspath(__file__))


def render_dashboard(ds: str):
    """Renderiza o dashboard.qmd numa pasta temporária e publica o HTML no S3.

    A pasta dags/ é um bind mount somente leitura na prática (o usuário do
    container não é o dono dos arquivos no host), então o Quarto trabalha
    numa cópia do .qmd e o resultado vai para o data lake.
    """
    key = f"{partition('dashboard', ds)}/dashboard.html"
    with tempfile.TemporaryDirectory() as workdir:
        shutil.copy(os.path.join(DAGS_FOLDER, "dashboard.qmd"), workdir)
        env = {**os.environ, "PYTHONPATH": DAGS_FOLDER, "DASHBOARD_DS": ds}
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


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

with DAG(
    'user_analytics_dag',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    max_active_runs=1,
    description='Cruza compras e reviews de clientes e gera métricas de comportamento',
) as dag:

    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket",
        bucket_name=BUCKET,
        aws_conn_id="aws_default"
    )

    movie_review_to_s3 = LocalFilesystemToS3Operator(
        task_id="movie_review_to_s3",
        filename="/opt/airflow/data/movie_review.csv",
        dest_key=partition("raw/movie_review", "{{ ds }}") + "/movie_review.csv",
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
        s3_key=partition("raw/user_purchase", "{{ ds }}") + "/user_purchase.csv",
        replace=True,
        pd_kwargs={"index": False},
    )
    
    train_sentiment_model = BashOperator(
        task_id="train_sentiment_model",
        bash_command=f"python {DAGS_FOLDER}/jobs/train_sentiment_model.py",
        env={"PYTHONPATH": DAGS_FOLDER},
        append_env=True,
    )

    movie_classifier = BashOperator(
        task_id="movie_classifier",
        bash_command=f"python {DAGS_FOLDER}/jobs/classify_reviews.py --ds " + "{{ ds }}",
        env={"PYTHONPATH": DAGS_FOLDER},
        append_env=True,
    )

    get_user_behaviour_metric = PythonOperator(
        task_id="get_user_behaviour_metric",
        python_callable=create_user_behaviour_metric,
        op_kwargs={"ds": "{{ ds }}"},
    )
        
    check_quality = PythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
        op_kwargs={"ds": "{{ ds }}"},
    )
    
    generate_dashboard = PythonOperator(
        task_id="generate_dashboard",
        python_callable=render_dashboard,
        op_kwargs={"ds": "{{ ds }}"},
    )

    create_s3_bucket >> [movie_review_to_s3, user_purchase_to_s3]
    create_s3_bucket >> train_sentiment_model
    [movie_review_to_s3, train_sentiment_model] >> movie_classifier
    [movie_classifier, user_purchase_to_s3] >> get_user_behaviour_metric >> check_quality >> generate_dashboard
