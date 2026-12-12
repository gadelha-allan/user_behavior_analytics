import sys
import random
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType

from user_analytics.storage import s3_settings

s3 = s3_settings()

spark = SparkSession.builder \
    .appName("MovieReviewClassifier") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.hadoop.fs.s3a.endpoint", s3.endpoint) \
    .config("spark.hadoop.fs.s3a.access.key", s3.access_key) \
    .config("spark.hadoop.fs.s3a.secret.key", s3.secret_key) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

def classify_text_mock(text):
    return random.choice([True, False])

classify_udf = udf(classify_text_mock, BooleanType())

input_path = "s3a://user-analytics/raw/movie_review.csv"
output_path = "s3a://user-analytics/clean/movie_review"

try:
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    classified_df = df.withColumn("positive_review", classify_udf(df["review_str"]))
    final_df = classified_df.select("cid", "positive_review")

    final_df.write.mode("overwrite").parquet(output_path)
    print("Processamento Spark concluído: Parquet gravado na camada Clean do S3!")

except Exception as e:
    print(f"ERRO FATAL NO SPARK: {e}")
    sys.exit(1)
finally:
    spark.stop()
