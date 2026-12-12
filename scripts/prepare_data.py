"""Baixa e prepara os datasets públicos usados pelo pipeline.

Roda no serviço ``data-prep`` do docker-compose, antes do Postgres de origem
subir, e grava tudo no volume compartilhado ``/data``:

- ``seed/user_purchase.csv``: dataset "Online Retail" (UCI), ~540 mil linhas
  de compras de um e-commerce do Reino Unido (dez/2010 a dez/2011). É
  carregado no Postgres de origem pelo script de init.
- ``imdb/train.parquet`` e ``imdb/test.parquet``: 50 mil reviews rotuladas do
  IMDB (Maas et al., 2011), usadas para treinar e avaliar o classificador.
- ``movie_review.csv``: reviews "escritas" pelos clientes. O dataset de
  compras não tem reviews, então cada cliente recebe de 1 a 5 reviews do
  split de teste do IMDB, sorteadas com semente fixa. O vínculo é sintético,
  mas o texto e o volume são reais.

Os downloads são pulados se os arquivos já existirem no volume.
"""

import io
import sys
import urllib.request
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

DATA_DIR = Path(sys.argv[1] if len(sys.argv) > 1 else "/data")

ONLINE_RETAIL_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
IMDB_URL = (
    "https://huggingface.co/datasets/stanfordnlp/imdb/resolve/main/plain_text/"
    "{split}-00000-of-00001.parquet"
)
SEED = 42
MAX_REVIEWS_PER_CUSTOMER = 5


def download(url: str) -> bytes:
    print(f"Baixando {url}")
    request = urllib.request.Request(url, headers={"User-Agent": "user-analytics-pipeline"})
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read()


def prepare_user_purchase(path: Path) -> pd.DataFrame:
    if path.exists():
        print(f"{path} já existe, pulando download")
        return pd.read_csv(path, usecols=["customer_id"])

    with zipfile.ZipFile(io.BytesIO(download(ONLINE_RETAIL_URL))) as archive:
        xlsx_name = next(n for n in archive.namelist() if n.endswith(".xlsx"))
        raw = pd.read_excel(archive.open(xlsx_name), dtype={"InvoiceNo": str, "StockCode": str})

    df = raw.rename(
        columns={
            "InvoiceNo": "invoice_number",
            "StockCode": "stock_code",
            "Description": "detail",
            "Quantity": "quantity",
            "InvoiceDate": "invoice_date",
            "UnitPrice": "unit_price",
            "CustomerID": "customer_id",
            "Country": "country",
        }
    )
    df["customer_id"] = df["customer_id"].astype("Int64")
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    print(f"{len(df)} compras gravadas em {path}")
    return df


def prepare_imdb(imdb_dir: Path) -> None:
    imdb_dir.mkdir(parents=True, exist_ok=True)
    for split in ("train", "test"):
        target = imdb_dir / f"{split}.parquet"
        if target.exists():
            print(f"{target} já existe, pulando download")
            continue
        target.write_bytes(download(IMDB_URL.format(split=split)))


def prepare_movie_reviews(path: Path, purchases: pd.DataFrame, imdb_test: Path) -> None:
    if path.exists():
        print(f"{path} já existe, pulando")
        return

    customers = np.sort(purchases["customer_id"].dropna().unique())
    rng = np.random.default_rng(SEED)
    reviews_per_customer = rng.integers(1, MAX_REVIEWS_PER_CUSTOMER + 1, size=len(customers))

    texts = pd.read_parquet(imdb_test, columns=["text"])["text"]
    picked = rng.choice(len(texts), size=reviews_per_customer.sum(), replace=False)

    df = pd.DataFrame(
        {
            "cid": np.repeat(customers, reviews_per_customer),
            "review_str": texts.iloc[picked].str.replace("<br />", " ", regex=False).values,
        }
    )
    df.to_csv(path, index=False)
    print(f"{len(df)} reviews de {len(customers)} clientes gravadas em {path}")


def main() -> None:
    purchases = prepare_user_purchase(DATA_DIR / "seed" / "user_purchase.csv")
    prepare_imdb(DATA_DIR / "imdb")
    prepare_movie_reviews(
        DATA_DIR / "movie_review.csv", purchases, DATA_DIR / "imdb" / "test.parquet"
    )


if __name__ == "__main__":
    main()
