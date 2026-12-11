import os
import sys
from datetime import datetime

import psycopg2
from dotenv import load_dotenv

from pipeline.quality import CONFIG_DIR, load_rule_specs, rule_status
from sources.postgres_source import connect_to_postgres

load_dotenv()
db_url = os.getenv("DB_URL")


def source_table(query):
    """The first pg.<table> a rule reads from, e.g. 'orders'."""
    return query.split("FROM pg.")[1].split()[0].strip("),;")


def run_rules(db_url, dataset="olist"):
    """Run every rule of a dataset. Returns the names of rules that breached the gate."""
    rules = load_rule_specs(CONFIG_DIR / f"{dataset}.yaml")
    run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
    print(f"Run ID: {run_id}  |  dataset: {dataset}  |  rules: {len(rules)}")

    duck = connect_to_postgres(db_url)
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    breaches = []

    for rule in rules:
        name, query = rule["name"], rule["sql"]
        table = source_table(query)
        count = duck.sql(f"SELECT COUNT(*) FROM ({query})").fetchall()[0][0]
        total = duck.sql(f"SELECT COUNT(*) FROM pg.{table}").fetchall()[0][0]
        status = rule_status(count, total, rule["severity"], rule["max_rejected_pct"])
        pct = 100.0 * count / total if total else 0.0

        cur.execute(
            "INSERT INTO dq_results (run_id, rule_name, rejected_count, status) VALUES (%s, %s, %s, %s)",
            (run_id, name, count, status),
        )

        if count > 0:  # quarantine the bad rows whatever the status
            for row in duck.sql(query).fetchall():
                cur.execute(
                    "INSERT INTO rejects (run_id, rule_name, source_table, row_data) VALUES (%s, %s, %s, %s)",
                    (run_id, name, table, str(row)),
                )

        if status == "fail":
            breaches.append(name)
        print(f"{name}: {count} rejected ({pct:.2f}% of {table}) -> {status}")

    conn.commit()
    cur.close()
    conn.close()
    return breaches


if __name__ == "__main__":
    dataset = sys.argv[1] if len(sys.argv) > 1 else "olist"
    breaches = run_rules(db_url, dataset)
    if breaches:
        print(f"QUALITY GATE FAILED: {len(breaches)} rule(s) over their limit: {', '.join(breaches)}")
        sys.exit(1)
    print("Quality gate passed")