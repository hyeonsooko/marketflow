import os
import boto3
import psycopg2
import pandas as pd
import tempfile
from dotenv import load_dotenv

# Explicit path works both locally and inside Docker
load_dotenv(dotenv_path=os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

def get_conn():
    return psycopg2.connect(
        host=os.getenv("REDSHIFT_HOST"),
        port=int(os.getenv("REDSHIFT_PORT", 5439)),
        dbname=os.getenv("REDSHIFT_DB"),
        user=os.getenv("REDSHIFT_USER"),
        password=os.getenv("REDSHIFT_PASSWORD"),
        sslmode="require",
    )

def load(date: str):
    # Read Parquet from S3 (works both locally and in Airflow container)
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION"),
    )

    s3_key = f"historical/date={date}/prices.parquet"
    bucket = os.getenv("S3_PROCESSED_BUCKET")

    # Download to temp file then read with pandas
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = tmp.name

    s3.download_file(bucket, s3_key, tmp_path)
    df = pd.read_parquet(tmp_path)
    os.unlink(tmp_path)
    print(f"Downloaded {len(df)} rows from s3://{bucket}/{s3_key}")

    # Add date back for the database row
    df["date"] = date

    conn = get_conn()
    cur = conn.cursor()

    cur.execute('TRUNCATE "raw".coin_prices')

    for _, row in df.iterrows():
        cur.execute("""
            INSERT INTO "raw".coin_prices
                (coin_id, symbol, coin_name, date, price_usd,
                 market_cap_usd, volume_usd, dq_flag, ingested_at, processed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            str(row["coin_id"]),
            str(row["symbol"]),
            str(row["coin_name"]),
            str(date),
            float(row["price_usd"]),
            float(row["market_cap_usd"]),
            float(row["volume_usd"]),
            str(row["dq_flag"]),
            str(row["ingested_at"]),
            str(row["processed_at"]),
        ))

    conn.commit()
    cur.close()
    conn.close()
    print(f"Inserted {len(df)} rows for {date} → raw.coin_prices")

if __name__ == "__main__":
    import sys
    date = sys.argv[1] if len(sys.argv) > 1 else "2026-03-15"
    load(date)