"""Integridade da DAG: carrega sem erros e mantém as configurações esperadas.

Precisa do Airflow instalado. Localmente é pulado se ele não existir; no CI
(variável CI definida) é obrigatório.
"""

import os
from pathlib import Path

import pytest

# No CI o Airflow é obrigatório: a falta dele deve quebrar o teste, não pulá-lo.
if not os.environ.get("CI"):
    pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS_FOLDER = Path(__file__).parents[1] / "dags"
DAG_ID = "user_analytics_dag"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)


def test_dag_carrega_sem_erros(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_configuracao_da_dag(dagbag):
    dag = dagbag.dags[DAG_ID]
    assert dag.catchup is False, "A DAG não deve ter o catchup ativado"
    assert dag.max_active_runs == 1, "A DAG deve limitar a concorrência a 1"


def test_dependencias_entre_tasks(dagbag):
    dag = dagbag.dags[DAG_ID]
    upstream = {task.task_id: set(task.upstream_task_ids) for task in dag.tasks}

    assert upstream == {
        "create_s3_bucket": set(),
        "movie_review_to_s3": {"create_s3_bucket"},
        "user_purchase_to_s3": {"create_s3_bucket"},
        "train_sentiment_model": {"create_s3_bucket"},
        "movie_classifier": {"movie_review_to_s3", "train_sentiment_model"},
        "get_user_behaviour_metric": {"movie_classifier", "user_purchase_to_s3"},
        "check_data_quality": {"get_user_behaviour_metric"},
        "generate_dashboard": {"check_data_quality"},
    }
