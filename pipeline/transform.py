from sources.postgres_source import connect_to_postgres
import os
from dotenv import load_dotenv
from datetime import date

load_dotenv()
db_url = os.getenv("DB_URL")

ENRICH_SELECT = """
WITH rates AS (
    SELECT
        rate_date,
        MAX(CASE WHEN target_currency = 'BRL' THEN rate END) AS brl_per_eur,
        MAX(CASE WHEN target_currency = 'USD' THEN rate END) AS usd_per_eur
    FROM pg.exchange_rates
    GROUP BY rate_date
),
order_rates AS (
    SELECT
        o.order_id,
        o.order_purchase_timestamp,
        (SELECT r.rate_date FROM rates r
         WHERE r.rate_date <= CAST(o.order_purchase_timestamp AS DATE)
         ORDER BY r.rate_date DESC LIMIT 1) AS rate_date
    FROM pg.orders o
)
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
    oi.freight_value,
    oi.price / r.brl_per_eur * r.usd_per_eur AS price_usd
FROM pg.order_items oi
JOIN pg.orders o ON oi.order_id = o.order_id
JOIN pg.customers c ON o.customer_id = c.customer_id
LEFT JOIN pg.products p ON oi.product_id = p.product_id
LEFT JOIN pg.category_translation ct ON p.product_category_name = ct.product_category_name
LEFT JOIN order_rates orr ON o.order_id = orr.order_id
LEFT JOIN rates r ON orr.rate_date = r.rate_date
WHERE {filter}
"""

ENRICH_SQL = "CREATE OR REPLACE TABLE pg.orders_enriched AS " + ENRICH_SELECT.format(filter="TRUE")

def nearest_prior_rate(target_date, available_dates):
    """Return the latest date on or before target_date, or None if none exists."""
    candidates = [d for d in available_dates if d <= target_date]
    return max(candidates) if candidates else None


def convert_to_usd(price_brl, brl_per_eur, usd_per_eur):
    """Convert BRL to USD by going through EUR, the base currency of the rates."""
    return price_brl / brl_per_eur * usd_per_eur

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