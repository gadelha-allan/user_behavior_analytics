"""Treina o classificador de sentimento com Spark ML no dataset IMDB.

Pipeline: RegexTokenizer -> StopWordsRemover -> HashingTF -> IDF ->
LogisticRegression. Treina no split de treino (25 mil reviews), avalia no
split de teste (25 mil) e salva o modelo e as métricas no data lake.

Se o modelo já existir, o treino é pulado; use --force para treinar de novo.
"""

import argparse
import json

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import IDF, HashingTF, RegexTokenizer, StopWordsRemover
from pyspark.sql import functions as F

from user_analytics.spark import build_spark_session

IMDB_DIR = "file:///opt/airflow/data/imdb"
MODEL_PATH = "s3a://user-analytics/models/sentiment_lr"
METRICS_PATH = "s3a://user-analytics/models/sentiment_lr_metrics"


def build_pipeline() -> Pipeline:
    return Pipeline(
        stages=[
            RegexTokenizer(inputCol="text", outputCol="tokens", pattern=r"[^a-z']+"),
            StopWordsRemover(inputCol="tokens", outputCol="words"),
            HashingTF(inputCol="words", outputCol="tf", numFeatures=1 << 16),
            IDF(inputCol="tf", outputCol="features", minDocFreq=5),
            LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.05),
        ]
    )


def load_split(spark, split: str):
    return (
        spark.read.parquet(f"{IMDB_DIR}/{split}.parquet")
        .withColumn("text", F.lower(F.regexp_replace("text", "<br\\s*/?>", " ")))
        .withColumn("label", F.col("label").cast("double"))
    )


def model_exists(spark) -> bool:
    try:
        PipelineModel.load(MODEL_PATH)
    except Exception:  # noqa: BLE001 - qualquer falha de leitura significa "não existe"
        return False
    return True


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="treina mesmo se o modelo existir")
    args = parser.parse_args()

    spark = build_spark_session("TrainSentimentModel")
    try:
        if not args.force and model_exists(spark):
            print(f"Modelo já existe em {MODEL_PATH}; treino pulado (use --force para refazer).")
            return

        train, test = load_split(spark, "train"), load_split(spark, "test")
        model = build_pipeline().fit(train)
        predictions = model.transform(test)

        accuracy = MulticlassClassificationEvaluator(
            labelCol="label", metricName="accuracy"
        ).evaluate(predictions)
        f1 = MulticlassClassificationEvaluator(labelCol="label", metricName="f1").evaluate(
            predictions
        )
        auc = BinaryClassificationEvaluator(labelCol="label").evaluate(predictions)
        metrics = {
            "train_rows": train.count(),
            "test_rows": test.count(),
            "accuracy": round(accuracy, 4),
            "f1": round(f1, 4),
            "roc_auc": round(auc, 4),
        }
        print(f"Métricas no split de teste do IMDB: {json.dumps(metrics)}")

        model.write().overwrite().save(MODEL_PATH)
        spark.createDataFrame([metrics]).coalesce(1).write.mode("overwrite").json(METRICS_PATH)
        print(f"Modelo salvo em {MODEL_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
