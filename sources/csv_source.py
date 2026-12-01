import os
import duckdb
import psycopg2 #used to connect
import yaml

# Convert the yaml file to python dictiionary
def load_config(path):
    with open(path) as f:
        return yaml.safe_load(f)
    
def load_csv_to_postgres(config_path, db_url):
    config = load_config(config_path)
    base_path = config["source"]["path"]

    conn =psycopg2.connect(db_url)
    cur = conn.cursor()
    duck = duckdb.connect()

    for table in config["tables"]:
        csv_file = os.path.join(base_path, table["file"])
        rel = duck.sql(f"SELECT * FROM read_csv_auto('{csv_file}')")
        cols = rel.columns
        rows = rel.fetchall()

        cur.execute(f"TRUNCATE TABLE {table['name']}")
        placeholders = ", ".join(["%s"] * len(cols))
        insert_sql = f"INSERT INTO {table['name']} ({', '.join(cols)}) VALUES ({placeholders})"
        cur.executemany(insert_sql, rows)
        print(f"Loaded {len(rows)} rows into {table['name']}")

    conn.commit()
    cur.close()
    conn.close()  

if __name__ == "__main__":
    config_path = "config/olist.yaml"
    db_url = "postgresql://postgres:postgres@localhost:5432/olist"
    load_csv_to_postgres(config_path, db_url)    

