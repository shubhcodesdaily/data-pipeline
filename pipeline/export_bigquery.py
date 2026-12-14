"""Copy the gold views from PostgreSQL to BigQuery: python3 -m pipeline.export_bigquery

PostgreSQL stays the system of record. BigQuery holds a read-only copy of the gold layer,
so dashboards (Power BI, Looker Studio) can read it from the cloud.

Each view is loaded with WRITE_TRUNCATE, so a rerun replaces the table instead of
appending: the export is idempotent. Row counts are checked after every load.

Needs (in .env, git-ignored):
  BQ_PROJECT                      your Google Cloud project id
  GOOGLE_APPLICATION_CREDENTIALS  path to the service-account key file (kept outside git)
  BQ_DATASET (default gold) and BQ_LOCATION (default EU) are optional.
Without BQ_PROJECT the step is skipped, so the pipeline still runs for anyone without BigQuery.
"""
import os
import sys
import tempfile

import psycopg2
from dotenv import load_dotenv

PG_TO_BQ = {
    "smallint": "INT64", "integer": "INT64", "bigint": "INT64",
    "numeric": "NUMERIC", "real": "FLOAT64", "double precision": "FLOAT64",
    "boolean": "BOOL", "date": "DATE",
    "timestamp without time zone": "DATETIME", "timestamp with time zone": "TIMESTAMP",
}


def bq_type(pg_type):
    """PostgreSQL column type -> BigQuery type. Anything unlisted is loaded as text."""
    return PG_TO_BQ.get(pg_type, "STRING")


def gold_views(cur):
    cur.execute("SELECT table_name FROM information_schema.views WHERE table_schema = 'gold' ORDER BY 1")
    return [row[0] for row in cur.fetchall()]


def view_schema(cur, view):
    cur.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'gold' AND table_name = %s ORDER BY ordinal_position", (view,))
    return [(name, bq_type(pg_type)) for name, pg_type in cur.fetchall()]


def dump_csv(cur, view, path):
    """Stream one view to a CSV file with a header row. Returns the number of data rows."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        cur.copy_expert(f"COPY (SELECT * FROM gold.{view}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
    return cur.rowcount          # rows PostgreSQL wrote, not file lines, so quoted newlines cannot skew it


def load_view(client, bigquery, project, dataset, view, schema, path, expected_rows):
    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=[bigquery.SchemaField(name, kind) for name, kind in schema],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    with open(path, "rb") as f:
        job = client.load_table_from_file(f, f"{project}.{dataset}.{view}", job_config=config)
    job.result()
    if job.output_rows != expected_rows:
        raise RuntimeError(f"{view}: PostgreSQL has {expected_rows} rows but BigQuery loaded {job.output_rows}")
    return job.output_rows


def export(db_url, project, dataset="gold", location="EU", client_factory=None):
    from google.cloud import bigquery            # imported here so unit tests need no Google packages
    client = (client_factory or bigquery.Client)(project=project)
    ds = bigquery.Dataset(f"{project}.{dataset}")
    ds.location = location
    client.create_dataset(ds, exists_ok=True)

    conn = psycopg2.connect(db_url)
    try:
        cur = conn.cursor()
        views = gold_views(cur)
        if not views:
            raise RuntimeError("No views in the gold schema. Run publish_gold first.")
        with tempfile.TemporaryDirectory() as tmp:
            for view in views:
                path = os.path.join(tmp, f"{view}.csv")
                rows = dump_csv(cur, view, path)
                loaded = load_view(client, bigquery, project, dataset, view, view_schema(cur, view), path, rows)
                print(f"{view}: {loaded} rows -> {project}.{dataset}.{view}")
    finally:
        conn.close()
    print(f"BigQuery export complete: {len(views)} tables")


if __name__ == "__main__":
    load_dotenv()
    project = os.getenv("BQ_PROJECT")
    if not project:
        print("BQ_PROJECT is not set: skipping the BigQuery export")
        sys.exit(0)
    try:
        export(os.getenv("DB_URL"), project, os.getenv("BQ_DATASET", "gold"), os.getenv("BQ_LOCATION", "EU"))
    except Exception as exc:
        print(f"BIGQUERY EXPORT FAILED: {exc}")
        sys.exit(1)