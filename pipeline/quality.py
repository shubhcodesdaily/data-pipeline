from pathlib import Path
import yaml

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"

def load_rules(path):
    with open(path) as f:
        config = yaml.safe_load(f)
    table = config.get("table", {}).get("name", "")
    return {
        rule["name"]: rule["sql"].replace("{table}", f"pg.{table}")
        for rule in config["quality_rules"]
    }

def load_rule_specs(path):
    """Full rule definitions from a dataset's YAML.

    Each rule has a name and SQL. Optional keys:
      severity          'error' (default) stops the run, 'warn' only reports
      max_rejected_pct  share of the source table allowed to fail (default 0)
    {table} in the SQL is replaced by pg.<table name from the config>.
    """
    with open(path) as f:
        config = yaml.safe_load(f)
    table = config.get("table", {}).get("name", "")
    return [
        {
            "name": rule["name"],
            "sql": rule["sql"].replace("{table}", f"pg.{table}"),
            "severity": rule.get("severity", "error"),
            "max_rejected_pct": float(rule.get("max_rejected_pct", 0)),
        }
        for rule in config["quality_rules"]
    ]


def rule_status(rejected, total_rows, severity, max_rejected_pct):
    """'pass' = nothing rejected, 'warn' = rejected but allowed, 'fail' = gate breached."""
    if rejected == 0:
        return "pass"
    pct = 100.0 * rejected / total_rows if total_rows else 100.0
    if severity == "error" and pct > max_rejected_pct:
        return "fail"
    return "warn"

RULES = {
    "orders_order_id_not_null":
        "SELECT * FROM pg.orders WHERE order_id IS NULL",

    "orders_purchase_ts_not_null":
        "SELECT * FROM pg.orders WHERE order_purchase_timestamp IS NULL",

    "order_items_price_non_negative":
        "SELECT * FROM pg.order_items WHERE price < 0",

    "orders_unique_order_id":
        "SELECT order_id FROM pg.orders GROUP BY order_id HAVING COUNT(*) > 1",

    "order_items_orphan_product":
        "SELECT oi.* FROM pg.order_items oi "
        "LEFT JOIN pg.products p ON oi.product_id = p.product_id "
        "WHERE p.product_id IS NULL",

    "order_items_null_product_id": 
        "SELECT * FROM pg.order_items WHERE product_id IS NULL",

    "customers_null_unique_id": 
        "SELECT * FROM pg.customers WHERE customer_unique_id IS NULL",

    "orders_orphan_customer": 
        "SELECT o.* FROM pg.orders o LEFT JOIN pg.customers c "
        "ON o.customer_id = c.customer_id WHERE c.customer_id IS NULL",

        "order_items_duplicate_item_id": 
        "SELECT order_id, order_item_id FROM pg.order_items "
        "GROUP BY order_id, order_item_id HAVING COUNT(*) > 1",

    "customers_duplicate_customer_id": 
        "SELECT customer_id FROM pg.customers "
        "GROUP BY customer_id HAVING COUNT(*) > 1",
    
    "order_items_negative_freight":
        "SELECT * FROM pg.order_items WHERE freight_value < 0",

    "orders_unknown_status":
        "SELECT * FROM pg.orders WHERE order_status NOT IN "
        "('delivered', 'shipped', 'canceled', 'unavailable', 'invoiced', "
        "'processing', 'created', 'approved')",

    "order_items_blank_seller":
        "SELECT * FROM pg.order_items WHERE seller_id IS NULL OR TRIM(seller_id) = ''",

        "exchange_rates_positive": (
        "SELECT * FROM pg.exchange_rates WHERE rate IS NULL OR rate <= 0"
    ),
    "exchange_rates_brl_usd_daily": (
        "SELECT rate_date FROM pg.exchange_rates GROUP BY rate_date "
        "HAVING COUNT(*) FILTER (WHERE target_currency IN ('BRL', 'USD')) < 2"
    ),
    "exchange_rates_brl_in_range": (
        "SELECT * FROM pg.exchange_rates "
        "WHERE target_currency = 'BRL' AND (rate < 2 OR rate > 10)"
    ),            
}

def delivery_status(order_status, delivered_at):
    if order_status == "delivered" and delivered_at is not None:
        return "delivered"
    if order_status in ("canceled", "unavailable"):
        return "not_fulfilled"
    return "in_progress"