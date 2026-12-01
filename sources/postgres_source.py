import duckdb

def connect_to_postgres(db_url):
    duck = duckdb.connect()
    duck.sql("INSTALL postgres")
    duck.sql("Load postgres")
    duck.sql(f"ATTACH '{db_url}' AS pg (TYPE postgres)")
    return duck