import sys
import os
import json
import boto3
import pandas as pd
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

load_dotenv()

IS_LOCAL = os.getenv("SPARK_ENV", "local") == "local"

COIN_METADATA = {
    "bitcoin":  ("BTC", "Bitcoin"),
    "ethereum": ("ETH", "Ethereum"),
    "solana":   ("SOL", "Solana"),
    "cardano":  ("ADA", "Cardano"),
    "polkadot": ("DOT", "Polkadot"),
}

def get_date_arg():
    for arg in sys.argv[1:]:
        if arg.startswith("--date="):
            return arg.split("=")[1]
    return (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")

def read_raw_local(date: str) -> list[dict]:
    year, month, day = date.split("-")
    path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "data", "raw", f"year={year}", f"month={month}", f"day={day}", "prices.json"
    )
    with open(path, "r") as f:
        return json.load(f)

def read_raw_s3(date: str) -> list[dict]:
    year, month, day = date.split("-")
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION"),
    )
    key = f"historical/year={year}/month={month}/day={day}/prices.json"
    obj = s3.get_object(Bucket=os.getenv("S3_RAW_BUCKET"), Key=key)
    return json.loads(obj["Body"].read())

def process(date: str):
    print(f"Mode     : {'LOCAL' if IS_LOCAL else 'S3'}")

    # ── Read ──────────────────────────────────────────────────────
    raw = read_raw_local(date) if IS_LOCAL else read_raw_s3(date)
    df = pd.DataFrame(raw)
    print(f"Reading  : {len(df)} raw records")

    # ── Clean ─────────────────────────────────────────────────────
    # Drop error rows
    if "error" in df.columns:
        df = df[df["error"].isna()].drop(columns=["error"])

    # Drop rows missing critical fields
    df = df.dropna(subset=["coin_id", "date", "price_usd"])

    # Cast types
    df["price_usd"]      = df["price_usd"].astype(float).round(6)
    df["market_cap_usd"] = df["market_cap_usd"].astype(float).round(2)
    df["volume_usd"]     = df["volume_usd"].astype(float).round(2)
    df["date"]           = pd.to_datetime(df["date"]).dt.date
    df["ingested_at"]    = pd.to_datetime(df["ingested_at"])
    df["processed_at"]   = datetime.now(timezone.utc)

    # Add coin metadata
    df["symbol"]    = df["coin_id"].map(lambda x: COIN_METADATA.get(x, ("UNK", "Unknown"))[0])
    df["coin_name"] = df["coin_id"].map(lambda x: COIN_METADATA.get(x, ("UNK", "Unknown"))[1])

    # Data quality flag
    def dq_flag(row):
        if row["price_usd"] <= 0:
            return "invalid_price"
        if row["volume_usd"] <= 0:
            return "zero_volume"
        return "ok"

    df["dq_flag"] = df.apply(dq_flag, axis=1)

    # ── Write ─────────────────────────────────────────────────────
    if IS_LOCAL:
        base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        out_dir = os.path.join(base, "data", "processed", f"date={date}")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, "prices.parquet")
        df.drop(columns=["date", "source"]).to_parquet(out_path, index=False)
        print(f"Writing  : {out_path}")
    else:
        import tempfile
        s3 = boto3.client(
            "s3",
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name=os.getenv("AWS_REGION"),
        )
        # delete=False and manual close before upload fixes Windows file lock
        tmp = tempfile.NamedTemporaryFile(suffix=".parquet", delete=False)
        tmp_path = tmp.name
        tmp.close()  # close before writing so pandas can access it

        df.drop(columns=["date", "source"], errors="ignore").to_parquet(tmp_path, index=False)

        key = f"historical/date={date}/prices.parquet"
        s3.upload_file(tmp_path, os.getenv("S3_PROCESSED_BUCKET"), key)
        os.unlink(tmp_path)  # now safe to delete
        print(f"Writing  : s3://{os.getenv('S3_PROCESSED_BUCKET')}/{key}")

    print(f"Done     : {len(df)} records processed for {date}")
    return len(df)

if __name__ == "__main__":
    date = get_date_arg()
    process(date)