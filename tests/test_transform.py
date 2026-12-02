from sources.postgres_source import connect_to_postgres
import os
from dotenv import load_dotenv
load_dotenv()
db_url = os.getenv("DB_URL")


def test_enriched_row_count_matches_order_items():
    duck = connect_to_postgres(db_url)
    enriched = duck.sql("SELECT COUNT(*) FROM pg.orders_enriched").fetchall()[0][0]
    items = duck.sql("SELECT COUNT(*) FROM pg.order_items").fetchall()[0][0]
    assert enriched == items


def test_enriched_has_no_duplicate_keys():
    duck = connect_to_postgres(db_url)
    dupes = duck.sql(
        "SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id)) FROM pg.orders_enriched"
    ).fetchall()[0][0]
    assert dupes == 0


def test_delivery_status_is_correct():
    duck = connect_to_postgres(db_url)
    wrong_delivered = duck.sql(
        "SELECT COUNT(*) FROM pg.orders_enriched "
        "WHERE delivery_status = 'delivered' AND delivered_at IS NULL"
    ).fetchall()[0][0]
    wrong_not_fulfilled = duck.sql(
        "SELECT COUNT(*) FROM pg.orders_enriched "
        "WHERE delivery_status = 'not_fulfilled' AND order_status NOT IN ('canceled', 'unavailable')"
    ).fetchall()[0][0]
    assert wrong_delivered == 0
    assert wrong_not_fulfilled == 0