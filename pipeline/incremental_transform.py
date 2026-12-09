import os
import argparse
import psycopg2
from dotenv import load_dotenv
from sources.postgres_source import connect_to_postgres
from pipeline.transform import ENRICH_SELECT
from pipeline.watermark import get_watermark, set_watermark

SOURCE = "orders_enriched"


def run(db_url, until=None):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    duck = connect_to_postgres(db_url)
    wm = get_watermark(cur, SOURCE)

    upper = f"o.order_purchase_timestamp <= TIMESTAMP '{until}'" if until else "TRUE"

    if wm is None:
        # First run: build the table from scratch, up to the cut-off
        duck.sql("CREATE OR REPLACE TABLE pg.orders_enriched AS " + ENRICH_SELECT.format(filter=upper))
        window = f"TRUE AND {upper.replace('o.order_purchase_timestamp', 'purchased_at')}"
    else:
        lower = f"o.order_purchase_timestamp > TIMESTAMP '{wm}'"
        window = f"purchased_at > TIMESTAMP '{wm}' AND {upper.replace('o.order_purchase_timestamp', 'purchased_at')}"
        # Delete then insert the window, so a rerun of the same window never duplicates rows
        duck.sql(f"DELETE FROM pg.orders_enriched WHERE {window}")
        duck.sql("INSERT INTO pg.orders_enriched " + ENRICH_SELECT.format(filter=f"{lower} AND {upper}"))

    processed = duck.sql(f"SELECT COUNT(*) FROM pg.orders_enriched WHERE {window}").fetchall()[0][0]
    new_wm = duck.sql("SELECT MAX(purchased_at) FROM pg.orders_enriched").fetchall()[0][0]

    if new_wm is not None:
        set_watermark(cur, SOURCE, new_wm)
    conn.commit()
    cur.close()
    conn.close()
    print(f"Processed {processed} order items. Watermark now {new_wm}")
    return processed


if __name__ == "__main__":
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--until", help="Simulate an earlier day by stopping at this timestamp")
    args = parser.parse_args()
    run(os.getenv("DB_URL"), args.until)