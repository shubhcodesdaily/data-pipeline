import os
import json
import time
import requests
import psycopg2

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

if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()
    data = fetch_rates("2016-01-01", "2018-12-31")
    save_raw(data, "frankfurter_rates_2016_2018.json")
    rows = flatten_rates(data)
    count = load_rates_to_postgres(rows, os.getenv("DB_URL"))
    print(f"Loaded {count} rate rows into exchange_rates")