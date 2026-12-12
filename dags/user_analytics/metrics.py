"""Métricas de comportamento por cliente e checagem de qualidade (DuckDB).

As funções recebem a conexão e os caminhos de entrada/saída, então rodam
igual contra o data lake (s3://...) e contra arquivos locais nos testes.
"""

import duckdb


class DataQualityError(ValueError):
    """As métricas geradas não passaram na checagem de qualidade."""


def behaviour_metrics_sql(purchases_path: str, reviews_path: str) -> str:
    """SELECT das métricas por cliente.

    Compras e reviews são agregadas por cliente antes do join; juntar as
    linhas brutas multiplicaria o valor gasto pelo número de reviews e o
    número de reviews pelo número de compras.
    """
    return f"""
        WITH purchases AS (
            SELECT
                customer_id,
                sum(quantity * unit_price) AS amount_spent
            FROM read_csv_auto('{purchases_path}', header = true)
            WHERE customer_id IS NOT NULL
            GROUP BY customer_id
        ),
        reviews AS (
            SELECT
                cid AS customer_id,
                count(*) FILTER (WHERE positive_review) AS num_positive_reviews,
                count(*) AS num_reviews
            FROM read_parquet('{reviews_path}')
            GROUP BY cid
        )
        SELECT
            p.customer_id,
            round(p.amount_spent, 2) AS amount_spent,
            r.num_positive_reviews,
            r.num_reviews
        FROM purchases AS p
        JOIN reviews AS r USING (customer_id)
        ORDER BY p.customer_id
    """


def write_behaviour_metrics(
    con: duckdb.DuckDBPyConnection, purchases_path: str, reviews_path: str, output_path: str
) -> None:
    query = behaviour_metrics_sql(purchases_path, reviews_path)
    con.execute(f"COPY ({query}) TO '{output_path}' (HEADER, DELIMITER ',')")


def check_metrics_quality(con: duckdb.DuckDBPyConnection, metrics_path: str) -> int:
    """Valida o CSV de métricas e devolve o número de linhas.

    Falha se o arquivo estiver vazio (sem linhas ou sem conteúdo algum) ou se
    houver customer_id nulo.
    """
    source = f"read_csv_auto('{metrics_path}', header = true)"
    try:
        row_count = con.execute(f"SELECT count(*) FROM {source}").fetchone()[0]
    except duckdb.Error as error:
        raise DataQualityError(f"Arquivo de métricas vazio ou ilegível: {metrics_path}") from error
    if row_count == 0:
        raise DataQualityError(f"Arquivo de métricas vazio: {metrics_path}")

    null_count = con.execute(f"SELECT count(*) FROM {source} WHERE customer_id IS NULL").fetchone()[
        0
    ]
    if null_count > 0:
        raise DataQualityError(f"{null_count} linha(s) com customer_id nulo em {metrics_path}")

    return row_count
