"""Classifica as reviews dos clientes com o modelo treinado no IMDB.

Lê a partição do dia de raw/movie_review, aplica o PipelineModel salvo
por train_sentiment_model.py e grava cid, positive_review e a probabilidade
da classe positiva em Parquet na mesma partição da camada clean.

Uso: classify_reviews.py --ds YYYY-MM-DD
"""

import argparse

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from user_analytics.spark import build_spark_session

MODEL_PATH = "s3a://user-analytics/models/sentiment_lr"
LAKE = "s3a://user-analytics"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ds", required=True, help="data da execução (partição)")
    args = parser.parse_args()
    input_path = f"{LAKE}/raw/movie_review/dt={args.ds}/movie_review.csv"
    output_path = f"{LAKE}/clean/movie_review/dt={args.ds}"

    spark = build_spark_session("ClassifyMovieReviews")
    try:
        reviews = (
            spark.read.option("header", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(input_path)
            .withColumn("cid", F.col("cid").cast("int"))
            .withColumn("text", F.lower(F.col("review_str")))
        )

        model = PipelineModel.load(MODEL_PATH)
        scored = model.transform(reviews).select(
            "cid",
            (F.col("prediction") == 1.0).alias("positive_review"),
            F.round(vector_to_array("probability")[1], 4).alias("positive_probability"),
        )

        scored.write.mode("overwrite").parquet(output_path)
        total = scored.count()
        positives = scored.filter("positive_review").count()
        print(f"{total} reviews classificadas ({positives} positivas) em {output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
