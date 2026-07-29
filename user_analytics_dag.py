from datetime import datetime
from airflow import DAG
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import duckdb


def create_user_behaviour_metric():
    con = duckdb.connect()
    
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("""
        CREATE SECRET (
            TYPE S3,
            KEY_ID 'minioadmin',
            SECRET 'minioadmin',
            REGION 'us-east-1',
            ENDPOINT 'minio:9000',
            URL_STYLE 'path',
            USE_SSL false
        );
    """)

    q = """
    COPY (
        WITH up AS (
          SELECT * FROM 's3://user-analytics/raw/user_purchase/user_purchase.csv'
        ), 
        mr AS (
          SELECT * FROM 's3://user-analytics/clean/movie_review/*.parquet'
        ) 
        SELECT 
          up.customer_id, 
          sum(up.quantity * up.unit_price) as amount_spent, 
          sum(CASE WHEN mr.positive_review THEN 1 ELSE 0 END) as num_positive_reviews, 
          count(mr.cid) as num_reviews 
        FROM up 
        JOIN mr ON up.customer_id = mr.cid 
        GROUP BY up.customer_id
    ) TO 's3://user-analytics/analytics/behaviour_metrics.csv' (HEADER, DELIMITER ',');
    """
    con.execute(q)
    print("Métricas geradas pelo DuckDB e gravadas na camada Analytics do S3!")


def check_data_quality():
    con = duckdb.connect()
    
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("""
        CREATE SECRET (
            TYPE S3,
            KEY_ID 'minioadmin',
            SECRET 'minioadmin',
            REGION 'us-east-1',
            ENDPOINT 'minio:9000',
            URL_STYLE 'path',
            USE_SSL false
        );
    """)
    
    file_path = "s3://user-analytics/analytics/behaviour_metrics.csv"
    
    row_count = con.execute(f"SELECT count(*) FROM '{file_path}'").fetchone()[0]
    if row_count == 0:
        raise ValueError("Data Quality Falhou: O arquivo de métricas no S3 está vazio!")
        
    null_count = con.execute(f"SELECT count(*) FROM '{file_path}' WHERE customer_id IS NULL").fetchone()[0]
    if null_count > 0:
        raise ValueError(f"Data Quality Falhou: Foram encontrados {null_count} customer_ids nulos!")
        
    print("Data Quality Aprovado via SQL! Dados prontos para o Dashboard.")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

user_analytics_bucket = "user-analytics"

with DAG(
    'user_analytics_dag',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    description='DAG to Pull user data and movie review data to analyze their behaviour'
) as dag:

    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket",
        bucket_name=user_analytics_bucket,
        aws_conn_id="aws_default"
    )

    movie_review_to_s3 = LocalFilesystemToS3Operator(
        task_id="movie_review_to_s3",
        filename="/opt/airflow/dags/movie_review.csv",
        dest_key="raw/movie_review.csv",
        dest_bucket=user_analytics_bucket,
        aws_conn_id="aws_default",
        replace=True,
    )

    user_purchase_to_s3 = SqlToS3Operator(
        task_id="user_purchase_to_s3",
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        query="select * from retail.user_purchase",
        s3_bucket=user_analytics_bucket,
        s3_key="raw/user_purchase/user_purchase.csv",
        replace=True,
    )
    
    movie_classifier = BashOperator(
        task_id="movie_classifier",
        bash_command="python /opt/airflow/dags/random_text_classification.py",
    )

    get_user_behaviour_metric = PythonOperator(
        task_id="get_user_behaviour_metric",
        python_callable=create_user_behaviour_metric,
    )
        
    check_quality = PythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
    )
    
    generate_dashboard = BashOperator(
        task_id="generate_dashboard",
        bash_command="cd /opt/airflow/dags && quarto render dashboard.qmd",
    )

    create_s3_bucket >> [movie_review_to_s3, user_purchase_to_s3]
    movie_review_to_s3 >> movie_classifier
    [movie_classifier, user_purchase_to_s3] >> get_user_behaviour_metric >> check_quality >> generate_dashboard
