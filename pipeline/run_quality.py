from sources.postgres_source import connect_to_postgres
from pipeline.quality import RULES
import psycopg2

DB_URL = "postgresql://postgres:postgres@localhost:5432/olist"


def run_rules(db_url):
    duck = connect_to_postgres(db_url)
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()

    for name, query in RULES.items():
        count = duck.sql(f"SELECT COUNT(*) FROM ({query})").fetchall()[0][0]
        status = "pass" if count == 0 else "fail"
        cur.execute(
            "INSERT INTO dq_results (rule_name, rejected_count, status) VALUES (%s, %s, %s)",
            (name, count, status),
        )
        print(f"{name}: {count} rejected ({status})")

    conn.commit()
    cur.close()
    conn.close()


if __name__ == "__main__":
    run_rules(DB_URL)