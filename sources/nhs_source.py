import csv
import sys
from datetime import datetime
from pathlib import Path

import psycopg2
import yaml
from dotenv import load_dotenv
from psycopg2.extras import execute_values

from pipeline.watermark import get_watermark, set_watermark

ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = ROOT / "config" / "nhs_ae.yaml"
TEXT_COLUMNS = {"org_code", "parent_org", "org_name"}


def parse_period(label):
    """'MSitAE-OCTOBER-2026' -> datetime.date(2026, 10, 1)"""
    _, month, year = label.split("-")
    return datetime.strptime(f"{month.title()} {year}", "%B %Y").date()


def is_total(raw_row, clean_row):
    """True for the national TOTAL row, however the file spells it."""
    return (
        raw_row["Period"].strip().upper() == "TOTAL"
        or clean_row["org_code"].strip().upper() == "TOTAL"
    )


def read_month(path, mapping):
    """Read one monthly CSV. Returns (period_start, rows).

    Checks that every expected column exists, that the file holds a single
    month, and that the TOTAL row equals the sum of the provider rows.
    The TOTAL row itself is not returned.
    """
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        missing = [c for c in ["Period", *mapping] if c not in reader.fieldnames]
        if missing:
            raise ValueError(f"{path.name}: missing columns {missing}")
        raw = [r for r in reader if any((v or "").strip() for v in r.values())]

    periods = {r["Period"] for r in raw if r["Period"].strip().upper() != "TOTAL"}
    if len(periods) != 1:
        raise ValueError(f"{path.name}: expected one period, found {periods}")
    period_start = parse_period(periods.pop())

    rows, total = [], None
    for r in raw:
        clean = {}
        for source_col, new_col in mapping.items():
            value = (r[source_col] or "").strip()
            if new_col in TEXT_COLUMNS:
                clean[new_col] = value
            else:
                clean[new_col] = int(value) if value else None
        if is_total(r, clean):
            total = clean
        else:
            rows.append(clean)

    if total is None:
        last = raw[-1]
        raise ValueError(
            f"{path.name}: no TOTAL row found. Last row starts: "
            f"{[last['Period'], last['Org Code'], last['Parent Org'], last['Org name']]}"
        )
    for col in mapping.values():
        if col in TEXT_COLUMNS:
            continue
        actual = sum(r[col] or 0 for r in rows)
        if actual != (total[col] or 0):
            raise ValueError(
                f"{path.name}: TOTAL mismatch on {col}: rows={actual}, total={total[col]}"
            )
    return period_start, rows


def create_table_sql(table, mapping):
    cols = ["period_start DATE NOT NULL"]
    for new_col in mapping.values():
        cols.append(f"{new_col} {'TEXT' if new_col in TEXT_COLUMNS else 'INTEGER'}")
    return f"CREATE TABLE IF NOT EXISTS {table} ({', '.join(cols)})"


def load(db_url, force=False):
    with open(CONFIG_PATH) as f:
        config = yaml.safe_load(f)
    table = config["table"]["name"]
    mapping = config["table"]["columns"]
    source = config["watermark"]["source_name"]
    files = sorted((ROOT / config["source"]["path"]).glob(config["source"]["file_pattern"]))

    # Read and validate every file BEFORE touching the database.
    months = sorted((read_month(p, mapping) for p in files), key=lambda m: m[0])

    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    cur.execute(create_table_sql(table, mapping))

    watermark = None if force else get_watermark(cur, source)
    if watermark is not None and hasattr(watermark, "date"):
        watermark = watermark.date()

    columns = ["period_start"] + list(mapping.values())
    loaded = 0
    for period_start, rows in months:
        if watermark is not None and period_start <= watermark:
            print(f"{period_start:%Y-%m}: already loaded, skipped")
            continue
        cur.execute(f"DELETE FROM {table} WHERE period_start = %s", (period_start,))
        execute_values(
            cur,
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s",
            [[period_start] + [r[c] for c in columns[1:]] for r in rows],
            page_size=5000,
        )
        set_watermark(cur, source, period_start)
        conn.commit()
        loaded += len(rows)
        print(f"{period_start:%Y-%m}: loaded {len(rows)} providers")

    print(f"Done. {loaded} new rows loaded.")
    cur.close()
    conn.close()


if __name__ == "__main__":
    import os

    load_dotenv()
    load(os.getenv("DB_URL"), force="--force" in sys.argv)