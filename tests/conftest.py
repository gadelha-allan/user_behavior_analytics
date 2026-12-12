from pathlib import Path

import duckdb
import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def con():
    connection = duckdb.connect()
    yield connection
    connection.close()


@pytest.fixture
def purchases_path() -> str:
    return str(FIXTURES / "user_purchase.csv")


@pytest.fixture
def reviews_path(con, tmp_path) -> str:
    """Reviews classificadas em Parquet, como o job Spark grava na camada clean."""
    path = tmp_path / "movie_review.parquet"
    con.execute(
        f"COPY (SELECT * FROM read_csv_auto('{FIXTURES / 'movie_review.csv'}')) "
        f"TO '{path}' (FORMAT parquet)"
    )
    return str(path)
