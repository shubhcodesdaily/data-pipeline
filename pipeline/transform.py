from sources.postgres_source import connect_to_postgres
import os
from dotenv import load_dotenv

load_dotenv()
db_url = os.getenv("DB_URL")

ENRICH_SQL = """
CREATE OR REPLACE TABLE pg.orders_enriched AS
SELECT
    oi.order_id,
    oi.order_item_id,
    o.order_status,
    CAST(o.order_purchase_timestamp AS TIMESTAMP) AS purchased_at,
    CAST(o.order_delivered_customer_date AS TIMESTAMP) AS delivered_at,
    DATE_DIFF('day', CAST(o.order_purchase_timestamp AS TIMESTAMP),
              CAST(o.order_delivered_customer_date AS TIMESTAMP)) AS delivery_days,
    CASE
        WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL THEN 'delivered'
        WHEN o.order_status IN ('canceled', 'unavailable') THEN 'not_fulfilled'
        ELSE 'in_progress'
    END AS delivery_status,          
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    oi.product_id,
    COALESCE(ct.product_category_name_english, p.product_category_name) AS category,
    oi.price,
    oi.freight_value
FROM pg.order_items oi
JOIN pg.orders o ON oi.order_id = o.order_id
JOIN pg.customers c ON o.customer_id = c.customer_id
LEFT JOIN pg.products p ON oi.product_id = p.product_id
LEFT JOIN pg.category_translation ct ON p.product_category_name = ct.product_category_name
"""


def build_enriched(db_url):
    duck = connect_to_postgres(db_url)
    duck.sql(ENRICH_SQL)
    count = duck.sql("SELECT COUNT(*) FROM pg.orders_enriched").fetchall()[0][0]
    grain = duck.sql(
        "SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id)) FROM pg.orders_enriched"
    ).fetchall()[0][0]
    print(f"orders_enriched: {count} rows, duplicate grain keys: {grain}")


if __name__ == "__main__":
    build_enriched(db_url)