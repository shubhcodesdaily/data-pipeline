import os
import subprocess
from sources.postgres_source import connect_to_postgres
from dotenv import load_dotenv
load_dotenv()
db_url = os.getenv("DB_URL")


def test_bad_row_is_quarantined():
    duck = connect_to_postgres(db_url)
    import psycopg2
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()

    cur.execute(
        "INSERT INTO order_items (order_id, order_item_id, product_id, seller_id, "
        "shipping_limit_date, price, freight_value) "
        "VALUES ('test_bad_order', 999, 'test_product', 'test_seller', NOW(), -5.00, 1.00)"
    )
    conn.commit()

    try:
        subprocess.run(["python3", "-m", "pipeline.run_quality"], check=True, capture_output=True)
        rule_hits = duck.sql(
            "SELECT COUNT(*) FROM pg.rejects WHERE rule_name = 'order_items_price_non_negative' "
            "AND row_data LIKE '%test_bad_order%'"
        ).fetchall()[0][0]
        assert rule_hits >= 1
    finally:
        cur.execute("DELETE FROM order_items WHERE order_id = 'test_bad_order'")
        cur.execute("DELETE FROM rejects WHERE row_data LIKE '%test_bad_order%'")
        conn.commit()
        cur.close()
        conn.close()