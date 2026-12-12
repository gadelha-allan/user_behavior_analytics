"""Testes da checagem de qualidade das métricas (user_analytics.metrics)."""

import pytest

from user_analytics.metrics import DataQualityError, check_metrics_quality

HEADER = "customer_id,amount_spent,num_positive_reviews,num_reviews\n"


@pytest.fixture
def write_metrics(tmp_path):
    def _write(content: str) -> str:
        path = tmp_path / "behaviour_metrics.csv"
        path.write_text(content)
        return str(path)

    return _write


def test_arquivo_valido_retorna_numero_de_linhas(con, write_metrics):
    path = write_metrics(HEADER + "1,25.5,2,3\n2,20.0,0,1\n")

    assert check_metrics_quality(con, path) == 2


def test_arquivo_sem_conteudo_falha(con, write_metrics):
    path = write_metrics("")

    with pytest.raises(DataQualityError, match="vazio"):
        check_metrics_quality(con, path)


def test_arquivo_so_com_cabecalho_falha(con, write_metrics):
    path = write_metrics(HEADER)

    with pytest.raises(DataQualityError, match="vazio"):
        check_metrics_quality(con, path)


def test_customer_id_nulo_falha(con, write_metrics):
    path = write_metrics(HEADER + "1,25.5,2,3\n,10.0,1,1\n,5.0,0,2\n")

    with pytest.raises(DataQualityError, match="2 linha"):
        check_metrics_quality(con, path)
