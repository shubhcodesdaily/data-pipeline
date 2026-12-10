from sources.postgres_source import connect_to_postgres
from pipeline.quality import load_rules, CONFIG_DIR
from datetime import datetime
import psycopg2
import os
import sys
from dotenv import load_dotenv

load_dotenv()
db_url = os.getenv("DB_URL")


def run_rules(db_url, dataset="olist"):
    rules = load_rules(CONFIG_DIR / f"{dataset}.yaml")
    run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
    print(f"Run ID: {run_id}  |  dataset: {dataset}  |  rules: {len(rules)}")

    duck = connect_to_postgres(db_url)
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()

    for name, query in rules.items():
        count = duck.sql(f"SELECT COUNT(*) FROM ({query})").fetchall()[0][0]
        status = "pass" if count == 0 else "fail"
        cur.execute(
            "INSERT INTO dq_results (run_id, rule_name, rejected_count, status) VALUES (%s, %s, %s, %s)",
            (run_id, name, count, status),
        )

        if count > 0:
            bad_rows = duck.sql(query).fetchall()
            for row in bad_rows:
                cur.execute(
                    "INSERT INTO rejects (run_id, rule_name, source_table, row_data) VALUES (%s, %s, %s, %s)",
                    (run_id, name, query.split("FROM pg.")[1].split()[0], str(row)),
                )

        print(f"{name}: {count} rejected ({status})")

    conn.commit()
    cur.close()
    conn.close()


if __name__ == "__main__":
    dataset = sys.argv[1] if len(sys.argv) > 1 else "olist"
    run_rules(db_url, dataset)