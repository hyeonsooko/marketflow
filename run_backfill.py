import time
from datetime import datetime, timedelta
from ingestion.coingecko_client import run

start_date = datetime(2025, 12, 1)
end_date   = datetime(2026, 3, 1)

current = start_date
while current <= end_date:
    date_str = current.strftime("%Y-%m-%d")
    run(date=date_str)
    time.sleep(6)   # CoinGecko free tier: ~10 calls/min — be respectful
    current += timedelta(days=1)