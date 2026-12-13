"""Recreate the gold views for a dataset: python3 -m pipeline.publish_gold [olist|nhs_ae]

Runs as the last step of a pipeline, after the gold tables are rebuilt. All views are
dropped and recreated in ONE transaction, so an analyst never sees a half-built schema.
"""
import os
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
FILES = {"olist": "gold_olist.sql", "nhs_ae": "gold_nhs.sql"}


def publish(db_url, dataset):
    sql = (SQL_DIR / FILES[dataset]).read_text()
    conn = psycopg2.connect(db_url)
    try:
        with conn, conn.cursor() as cur:      # commits on success, rolls back on error
            cur.execute(sql)
            cur.execute("SELECT COUNT(*) FROM information_schema.views WHERE table_schema = 'gold'")
            print(f"Gold schema published for {dataset}: {cur.fetchone()[0]} views in total")
    finally:
        conn.close()


if __name__ == "__main__":
    load_dotenv()
    dataset = sys.argv[1] if len(sys.argv) > 1 else "olist"
    if dataset not in FILES:
        print(f"Unknown dataset '{dataset}'. Choose from: {', '.join(FILES)}")
        sys.exit(2)
    publish(os.getenv("DB_URL"), dataset)