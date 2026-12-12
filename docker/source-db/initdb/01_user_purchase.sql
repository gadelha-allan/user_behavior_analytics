-- Executado automaticamente pelo entrypoint do Postgres na primeira vez que o
-- container do banco de origem sobe (volume vazio).

CREATE SCHEMA IF NOT EXISTS retail;

CREATE TABLE IF NOT EXISTS retail.user_purchase (
    invoice_number VARCHAR(20),
    stock_code     VARCHAR(20),
    detail         VARCHAR(1000),
    quantity       INTEGER,
    invoice_date   TIMESTAMP,
    unit_price     NUMERIC(8, 3),
    customer_id    INTEGER,
    country        VARCHAR(50)
);

COPY retail.user_purchase
FROM '/data/seed/user_purchase.csv'
WITH (FORMAT csv, HEADER true);
