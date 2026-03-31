# MarketFlow 📈
### End-to-End Financial Data Pipeline

A production-style batch data pipeline that ingests daily crypto market data, processes and validates it, loads it into a cloud data warehouse, and transforms it into analytics-ready models — fully orchestrated on a daily schedule.

---

## Architecture

```
CoinGecko API (free)
        │
        ▼
[Airflow DAG — daily 6am UTC]
        │
        ├── Task 1: Python ingestion
        │           └── raw JSON → S3 raw zone
        │                (partitioned by year/month/day)
        │
        ├── Task 2: pandas processing
        │           └── clean + validate + enrich
        │           └── Parquet → S3 processed zone
        │                (partitioned by date)
        │
        ├── Task 3: Redshift load
        │           └── S3 Parquet → raw.coin_prices
        │
        └── Task 4: dbt run + test
                    ├── staging/   (1:1 from raw, light cleaning)
                    ├── intermediate/  (business logic, daily returns)
                    └── marts/
                          ├── fact_prices
                          ├── dim_coins
                          └── agg_daily_returns (7d + 30d rolling avg)
```

## Stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.9 (Docker) |
| Ingestion | Python, CoinGecko API |
| Processing | pandas, pyarrow |
| Storage | AWS S3 (raw + processed zones) |
| Warehouse | Amazon Redshift Serverless |
| Transformation | dbt (dbt-redshift) |
| Infrastructure | Docker, AWS IAM |

---

## Data

**Source:** CoinGecko public API — no API key required

**Coins tracked:** Bitcoin, Ethereum, Solana, Cardano, Polkadot

**Coverage:** Dec 2025 – present (daily OHLCV)

**Volume:** ~5 coins × 90+ days = 450+ rows in warehouse

---

## dbt Models

```
models/
├── staging/
│   ├── stg_coin_prices.sql     # cleaned prices from raw.coin_prices
│   └── stg_coins.sql           # unique coin reference list
├── intermediate/
│   └── int_daily_prices.sql    # daily returns, price direction
└── marts/
    ├── fact_prices.sql          # one row per coin per day
    ├── dim_coins.sql            # coin dimension table
    └── agg_daily_returns.sql    # 7d + 30d rolling avg returns
```

**Tests:** 15+ data quality tests including uniqueness, not-null, and accepted range checks on price values.

---

## Project Structure

```
marketflow/
├── ingestion/
│   └── coingecko_client.py     # fetch + upload to S3 raw zone
├── processing/
│   └── glue_job.py             # clean, validate, write Parquet to S3
├── load_to_redshift.py         # load S3 Parquet → Redshift
├── airflow/
│   └── dags/
│       └── marketflow_dag.py   # Airflow DAG (4 tasks)
├── dbt/
│   └── marketflow/             # dbt project
├── run_backfill.py             # backfill historical data
├── docker-compose.yml          # Airflow + Postgres
└── .env.example                # environment variable template
```

---

## Key Design Decisions

**Two-zone S3 data lake** — raw JSON preserves the original API response exactly as received. Processed Parquet is cleaned and typed. This means you can always reprocess from raw if transformation logic changes.

**Idempotent loads** — the Redshift load truncates and reinserts, so re-running a failed DAG never creates duplicate rows.

**dbt staging → intermediate → marts** — staging is 1:1 from source for full lineage traceability. Business logic (daily return calculations, rolling averages) is isolated in intermediate. Marts are purpose-built for analysts.

**pandas over PySpark locally** — PySpark requires Hadoop native libraries on Windows which adds significant setup friction. pandas handles this data volume (450 rows) with identical transformation logic, and the script is designed to run on AWS Glue in production.

---

## Sample Queries

```sql
-- Latest price for each coin
SELECT coin_id, symbol, price_date, price_usd
FROM marts.fact_prices
WHERE price_date = (SELECT MAX(price_date) FROM marts.fact_prices)
ORDER BY price_usd DESC;

-- 7-day rolling average return by coin
SELECT coin_id, symbol, price_date,
       price_usd,
       rolling_7d_avg_return,
       rolling_30d_avg_return
FROM marts.agg_daily_returns
ORDER BY coin_id, price_date DESC;

-- Best performing coin by average daily return
SELECT coin_id, symbol,
       ROUND(AVG(daily_return_pct), 4) AS avg_daily_return
FROM marts.fact_prices
WHERE daily_return_pct IS NOT NULL
GROUP BY coin_id, symbol
ORDER BY avg_daily_return DESC;
```
