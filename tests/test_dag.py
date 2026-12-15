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

from datetime import UTC

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS_FOLDER = Path(__file__).parents[1] / "dags"
DAG_ID = "user_analytics_dag"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER))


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


def test_caminho_das_metricas_passa_por_xcom(dagbag):
    """A checagem de qualidade recebe o caminho gerado pela task anterior via XCom."""
    from airflow.sdk.definitions.xcom_arg import XComArg

    dag = dagbag.dags[DAG_ID]
    check = dag.get_task("check_data_quality")
    (metrics_path,) = check.op_args
    assert isinstance(metrics_path, XComArg)
    assert metrics_path.operator.task_id == "get_user_behaviour_metric"


def test_data_da_particao_com_e_sem_logical_date(dagbag):
    """Execuções agendadas usam a data lógica; manuais sem ela usam o run_after."""
    from datetime import datetime
    from types import SimpleNamespace

    from user_analytics_dag import RUN_DATE

    template = dagbag.dags[DAG_ID].get_template_env().from_string(RUN_DATE)
    dag_run = SimpleNamespace(run_after=datetime(2026, 12, 15, 1, 35, tzinfo=UTC))

    assert template.render(dag_run=dag_run) == "2026-12-15"
    logical_date = datetime(2026, 12, 10, tzinfo=UTC)
    assert template.render(dag_run=dag_run, logical_date=logical_date) == "2026-12-10"
