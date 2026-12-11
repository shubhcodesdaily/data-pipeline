"""Download new NHS England monthly A&E files.  Run: python3 -m sources.nhs_fetch [--dry-run]

NHS England publishes one page per financial year, with one CSV link per month.
This script reads the page(s), finds months NEWER than the latest one already in
the database, and saves each as data/raw/nhs_ae/nhs_ae_YYYY-MM.csv.
It only downloads. Loading is done by sources.nhs_source (next pipeline step).
"""
import os
import re
import sys
import ssl
import time
import urllib.error
import urllib.request
from datetime import date, datetime
from html import unescape
from pathlib import Path
from urllib.parse import urljoin

import psycopg2
import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = ROOT / "config" / "nhs_ae.yaml"
PAGE = ("https://www.england.nhs.uk/statistics/statistical-work-areas/"
        "ae-waiting-times-and-activity/ae-attendances-and-emergency-admissions-{fy}/")
HEADERS = {"User-Agent": "Mozilla/5.0 (data-pipeline portfolio project)"}
TIMEOUT_S = 30
ATTEMPTS = 3


try:
    import certifi
    SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())
except ImportError:
    SSL_CONTEXT = None  # fall back to the system certificates

# e.g. November-2026-CSV-Y76asW.csv  or  August-2026-Revised-12.11.26-CSV-28KB-Pq49Sq.csv
CSV_NAME = re.compile(r"^([A-Za-z]+)-(\d{4})-(?:Revised-[\d.]+-)?CSV[^/]*\.csv$", re.IGNORECASE)


def fy_slug(month):
    """Financial year page slug for a month: date(2026, 11, 1) -> '2026-27'; date(2027, 2, 1) -> '2026-27'."""
    start = month.year if month.month >= 4 else month.year - 1
    return f"{start}-{str(start + 1)[-2:]}"


def next_month(d):
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)


def parse_csv_links(html, base_url):
    """Find monthly provider CSV links. Returns {month_start_date: url}.

    Ignores everything that is not a '<Month>-<Year>-...CSV....csv' file, so the
    ECDS spreadsheets, commentary PDFs and Excel files on the page are skipped.
    """
    found = {}
    for href in re.findall(r'href="([^"]+)"', html):
        url = urljoin(base_url, unescape(href))
        match = CSV_NAME.match(url.rsplit("/", 1)[-1])
        if not match:
            continue
        try:
            month = datetime.strptime(f"{match.group(1).title()} {match.group(2)}", "%B %Y").date()
        except ValueError:
            continue
        found[month] = url
    return found


def newer_months(links, latest_loaded):
    """Months on the page that are newer than what we already hold, oldest first."""
    return sorted(m for m in links if latest_loaded is None or m > latest_loaded)


def http_get(url):
    """GET with a timeout and retries. Returns bytes, or None on 404 (page/file not published yet)."""
    last_error = None
    for attempt in range(1, ATTEMPTS + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=TIMEOUT_S, context=SSL_CONTEXT) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            last_error = exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
        if attempt < ATTEMPTS:
            time.sleep(2 * attempt)
    raise RuntimeError(f"Could not fetch {url} after {ATTEMPTS} attempts: {last_error}")


def looks_like_csv(data):
    """A real data file, not an HTML error page or an empty download."""
    head = data[:2000].decode("utf-8-sig", errors="replace").lstrip().lower()
    return len(data) > 1000 and not head.startswith("<") and "period" in head and "," in head


def latest_loaded_month(db_url):
    """Newest month in the database, or None if nothing is loaded yet."""
    conn = psycopg2.connect(db_url)
    try:
        cur = conn.cursor()
        cur.execute("SELECT to_regclass('nhs_ae_monthly')")
        if cur.fetchone()[0] is None:
            return None
        cur.execute("SELECT MAX(period_start) FROM nhs_ae_monthly")
        return cur.fetchone()[0]
    finally:
        conn.close()


def fetch_new(db_url, today=None, dry_run=False, get=http_get):
    today = today or date.today()
    with open(CONFIG_PATH) as f:
        out_dir = ROOT / yaml.safe_load(f)["source"]["path"]
    out_dir.mkdir(parents=True, exist_ok=True)

    latest = latest_loaded_month(db_url)
    print(f"Latest month in the database: {latest:%Y-%m}" if latest else "Nothing loaded yet")

    # Check every financial-year page from the first month we need up to today.
    first_needed = next_month(latest) if latest else date(today.year - 3, 4, 1)
    slugs, m = [], first_needed
    while m <= today:
        if fy_slug(m) not in slugs:
            slugs.append(fy_slug(m))
        m = next_month(m)

    links = {}
    for slug in slugs:
        url = PAGE.format(fy=slug)
        body = get(url)
        if body is None:
            print(f"{slug}: page not published yet")
            continue
        page_links = parse_csv_links(body.decode("utf-8", errors="replace"), url)
        if not page_links:
            raise RuntimeError(f"{url} has no monthly CSV links. The page layout may have changed.")
        links.update(page_links)

    wanted = newer_months(links, latest)
    if not wanted:
        print("No new months published. Nothing to download.")
        return []

    saved = []
    for month in wanted:
        target = out_dir / f"nhs_ae_{month:%Y-%m}.csv"
        if target.exists():
            print(f"{month:%Y-%m}: file already downloaded, skipped")
            continue
        if dry_run:
            print(f"{month:%Y-%m}: would download {links[month]}")
            continue
        data = get(links[month])
        if data is None or not looks_like_csv(data):
            raise RuntimeError(f"{month:%Y-%m}: download from {links[month]} is not a valid CSV file")
        tmp = target.with_suffix(".tmp")
        tmp.write_bytes(data)
        tmp.rename(target)          # only appears under its final name once complete
        saved.append(target)
        print(f"{month:%Y-%m}: downloaded {len(data) // 1024} KB -> {target.name}")
    return saved


if __name__ == "__main__":
    load_dotenv()
    try:
        fetch_new(os.getenv("DB_URL"), dry_run="--dry-run" in sys.argv)
    except Exception as exc:
        print(f"FETCH FAILED: {exc}")
        sys.exit(1)