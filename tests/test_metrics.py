"""Testes da SQL de métricas por cliente, rodando o DuckDB contra fixtures locais.

Fixtures (tests/fixtures):
- cliente 1: 2 compras (2 x 10,00 + 1 x 5,50) e 3 reviews, 2 positivas
- cliente 2: 1 compra (3 x 10,00) e 1 cancelamento (-1 x 10,00), 1 review negativa
- cliente 3: compra sem review (fica de fora do join)
- cliente 4: review sem compra (fica de fora do join)
- uma compra sem customer_id (ignorada)
"""

import csv

from user_analytics.metrics import behaviour_metrics_sql, write_behaviour_metrics

EXPECTED = [
    (1, 25.50, 2, 3),
    (2, 20.00, 0, 1),
]


def test_metricas_por_cliente(con, purchases_path, reviews_path):
    rows = con.execute(behaviour_metrics_sql(purchases_path, reviews_path)).fetchall()

    assert [(cid, float(amount), pos, total) for cid, amount, pos, total in rows] == EXPECTED


def test_valor_gasto_nao_e_multiplicado_pelo_numero_de_reviews(con, purchases_path, reviews_path):
    rows = con.execute(behaviour_metrics_sql(purchases_path, reviews_path)).fetchall()
    cliente_1 = next(row for row in rows if row[0] == 1)

    # 3 reviews x 25,50 seria 76,50 se o join fosse feito antes da agregação
    assert float(cliente_1[1]) == 25.50
    assert cliente_1[3] == 3


def test_clientes_sem_compra_ou_sem_review_ficam_de_fora(con, purchases_path, reviews_path):
    rows = con.execute(behaviour_metrics_sql(purchases_path, reviews_path)).fetchall()

    assert {row[0] for row in rows} == {1, 2}


def test_write_grava_csv_com_cabecalho(con, purchases_path, reviews_path, tmp_path):
    output = tmp_path / "behaviour_metrics.csv"

    write_behaviour_metrics(con, purchases_path, reviews_path, str(output))

    with output.open() as file:
        rows = list(csv.DictReader(file))
    assert list(rows[0]) == ["customer_id", "amount_spent", "num_positive_reviews", "num_reviews"]
    assert [
        (
            int(r["customer_id"]),
            float(r["amount_spent"]),
            int(r["num_positive_reviews"]),
            int(r["num_reviews"]),
        )
        for r in rows
    ] == EXPECTED
