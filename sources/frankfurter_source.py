import os
import json
import time
import requests
import psycopg2
from datetime import date, datetime, timedelta
from pipeline.watermark import get_watermark, set_watermark

BASE_URL = "https://api.frankfurter.dev/v1"
RAW_DIR = "data/raw"


def fetch_rates(start, end, retries=3):
    url = f"{BASE_URL}/{start}..{end}"
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as err:
            print(f"Attempt {attempt} failed: {err}")
            if attempt == retries:
                raise
            time.sleep(2 ** attempt)


def save_raw(payload, name):
    os.makedirs(RAW_DIR, exist_ok=True)
    path = os.path.join(RAW_DIR, name)
    with open(path, "w") as f:
        json.dump(payload, f)
    return path

def flatten_rates(payload):
    rows = []
    base = payload["base"]
    for date, rates in payload["rates"].items():
        for currency, rate in rates.items():
            rows.append((date, base, currency, rate))
    return rows


from psycopg2.extras import execute_values

DB_URL = os.getenv("DB_URL")


def load_rates_to_postgres(rows, db_url):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS exchange_rates (
            rate_date DATE,
            base_currency TEXT,
            target_currency TEXT,
            rate NUMERIC
        )
        """
    )
    cur.execute("TRUNCATE TABLE exchange_rates")
    execute_values(
        cur,
        "INSERT INTO exchange_rates (rate_date, base_currency, target_currency, rate) VALUES %s",
        rows,
        page_size=5000,
    )
    conn.commit()
    cur.close()
    conn.close()
    return len(rows)


SOURCE = "frankfurter_rates"


def load_incremental(db_url):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    watermark = get_watermark(cur, SOURCE, "SELECT MAX(rate_date) FROM exchange_rates")

    if watermark is None:
        start = date(2016, 1, 1)
    else:
        if isinstance(watermark, datetime):
            watermark = watermark.date()
        start = watermark + timedelta(days=1)
    end = date.today()

    if start > end:
        print("Rates already up to date")
        conn.close()
        return 0

    data = fetch_rates(start.isoformat(), end.isoformat())
    save_raw(data, f"frankfurter_rates_{start}_{end}.json")
    rows = flatten_rates(data)

    if rows:
        execute_values(
            cur,
            "INSERT INTO exchange_rates (rate_date, base_currency, target_currency, rate) VALUES %s "
            "ON CONFLICT (rate_date, target_currency) DO UPDATE SET rate = EXCLUDED.rate",
            rows,
            page_size=5000,
        )
        set_watermark(cur, SOURCE, max(r[0] for r in rows))

    conn.commit()
    cur.close()
    conn.close()
    print(f"Rates {start} to {end}: {len(rows)} new or updated rows")
    return len(rows)

if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()
    load_incremental(os.getenv("DB_URL"))

