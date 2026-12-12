"""Classifica as reviews dos clientes com o modelo treinado no IMDB.

Lê raw/movie_review.csv, aplica o PipelineModel salvo por
train_sentiment_model.py e grava cid, positive_review e a probabilidade
da classe positiva em Parquet na camada clean.
"""

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from user_analytics.spark import build_spark_session

MODEL_PATH = "s3a://user-analytics/models/sentiment_lr"
INPUT_PATH = "s3a://user-analytics/raw/movie_review.csv"
OUTPUT_PATH = "s3a://user-analytics/clean/movie_review"


def main() -> None:
    spark = build_spark_session("ClassifyMovieReviews")
    try:
        reviews = (
            spark.read.option("header", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(INPUT_PATH)
            .withColumn("cid", F.col("cid").cast("int"))
            .withColumn("text", F.lower(F.col("review_str")))
        )

        model = PipelineModel.load(MODEL_PATH)
        scored = model.transform(reviews).select(
            "cid",
            (F.col("prediction") == 1.0).alias("positive_review"),
            F.round(vector_to_array("probability")[1], 4).alias("positive_probability"),
        )

        scored.write.mode("overwrite").parquet(OUTPUT_PATH)
        total = scored.count()
        positives = scored.filter("positive_review").count()
        print(f"{total} reviews classificadas ({positives} positivas) em {OUTPUT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
