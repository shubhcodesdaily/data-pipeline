import os
from sources.postgres_source import connect_to_postgres
from dotenv import load_dotenv

load_dotenv()

db_url = os.getenv("DB_URL")
OUT_DIR = "data/clean"
CSV_DIR = "data/raw"

# Only the clean, analytics-ready tables. rejects and dq_results are excluded on purpose.
CLEAN_TABLES = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def export_all(db_url):
    os.makedirs(OUT_DIR, exist_ok=True)
    duck = connect_to_postgres(db_url)

    for table, csv_name in CLEAN_TABLES.items():
        out_path = os.path.join(OUT_DIR, f"{table}.parquet")
        duck.sql(f"COPY pg.{table} TO '{out_path}' (FORMAT PARQUET)")

        csv_size = os.path.getsize(os.path.join(CSV_DIR, csv_name))
        parquet_size = os.path.getsize(out_path)
        saving = (1 - parquet_size / csv_size) * 100
        print(f"{table}: CSV {csv_size/1e6:.1f} MB -> Parquet {parquet_size/1e6:.1f} MB ({saving:.0f}% smaller)")


if __name__ == "__main__":
    export_all(db_url)