import requests
import json
import boto3
import os
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

COINS = ["bitcoin", "ethereum", "solana", "cardano", "polkadot"]
BASE_URL = "https://api.coingecko.com/api/v3"


def get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION"),
    )


def fetch_market_data(date: str) -> list[dict]:
    """
    Fetch price, market cap, and volume for all coins for a given date.
    date format: "YYYY-MM-DD"
    """
    results = []

    for coin in COINS:
        url = f"{BASE_URL}/coins/{coin}/market_chart"
        params = {
            "vs_currency": "usd",
            "days": 1,
            "interval": "daily",
        }

        try:
            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()

            prices = data.get("prices", [])
            market_caps = data.get("market_caps", [])
            volumes = data.get("total_volumes", [])

            record = {
                "coin_id": coin,
                "date": date,
                "price_usd": prices[-1][1] if prices else None,
                "market_cap_usd": market_caps[-1][1] if market_caps else None,
                "volume_usd": volumes[-1][1] if volumes else None,
                "ingested_at": datetime.utcnow().isoformat(),
                "source": "coingecko_batch",
            }
            results.append(record)
            print(f"  Fetched {coin}: ${record['price_usd']:,.2f}")

        except Exception as e:
            print(f"  ERROR fetching {coin}: {e}")
            results.append({
                "coin_id": coin,
                "date": date,
                "error": str(e),
                "ingested_at": datetime.utcnow().isoformat(),
            })

    return results


def upload_to_s3(data: list[dict], date: str):
    """Upload raw JSON to S3 raw zone, partitioned by date."""
    s3 = get_s3_client()
    bucket = os.getenv("S3_RAW_BUCKET")

    year, month, day = date.split("-")
    key = f"historical/year={year}/month={month}/day={day}/prices.json"

    body = json.dumps(data, indent=2)
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
    print(f"  Uploaded {len(data)} records → s3://{bucket}/{key}")


def run(date: str = None):
    if date is None:
        date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    print(f"--- Ingesting {date} ---")
    data = fetch_market_data(date)
    upload_to_s3(data, date)
    print(f"--- Done ---\n")


if __name__ == "__main__":
    run()