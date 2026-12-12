"""Acesso ao data lake (MinIO/S3) a partir de variáveis de ambiente.

As credenciais ficam no arquivo .env (veja .env.example) e chegam aos
containers pelo docker-compose. Este módulo é usado pela DAG, pelo job Spark
e pelo dashboard, para que nenhum deles tenha credenciais escritas no código.
"""

import os
from dataclasses import dataclass
from urllib.parse import urlparse


@dataclass(frozen=True)
class S3Settings:
    endpoint: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"

    @property
    def host(self) -> str:
        """Endpoint sem o esquema (ex.: ``minio:9000``), como o DuckDB espera."""
        return urlparse(self.endpoint).netloc

    @property
    def use_ssl(self) -> bool:
        return urlparse(self.endpoint).scheme == "https"


def s3_settings() -> S3Settings:
    """Lê a configuração do data lake das variáveis de ambiente ``S3_*``."""
    try:
        return S3Settings(
            endpoint=os.environ["S3_ENDPOINT"],
            access_key=os.environ["S3_ACCESS_KEY"],
            secret_key=os.environ["S3_SECRET_KEY"],
            region=os.environ.get("S3_REGION", "us-east-1"),
        )
    except KeyError as missing:
        raise RuntimeError(
            f"Variável de ambiente {missing} não definida. Copie .env.example para .env."
        ) from None


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def duckdb_connection(settings: S3Settings | None = None):
    """Abre uma conexão DuckDB em memória já autenticada no data lake."""
    import duckdb

    s = settings or s3_settings()
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        CREATE SECRET (
            TYPE S3,
            KEY_ID {_sql_literal(s.access_key)},
            SECRET {_sql_literal(s.secret_key)},
            REGION {_sql_literal(s.region)},
            ENDPOINT {_sql_literal(s.host)},
            URL_STYLE 'path',
            USE_SSL {str(s.use_ssl).lower()}
        );
        """
    )
    return con
