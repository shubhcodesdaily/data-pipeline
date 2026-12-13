import os

import psycopg2
from dotenv import load_dotenv

GOLD_SQL = """
DROP TABLE IF EXISTS nhs_ae_gold CASCADE;

CREATE TABLE nhs_ae_gold AS
WITH base AS (
    SELECT
        period_start, org_code, org_name, parent_org,
        COALESCE(att_type1, 0) + COALESCE(book_att_type1, 0)   AS att_t1,
        COALESCE(att_type2, 0) + COALESCE(book_att_type2, 0)   AS att_t2,
        COALESCE(att_other, 0) + COALESCE(book_att_other, 0)   AS att_oth,
        COALESCE(over4_type1, 0) + COALESCE(book_over4_type1, 0) AS over_t1,
        COALESCE(over4_type2, 0) + COALESCE(book_over4_type2, 0) AS over_t2,
        COALESCE(over4_other, 0) + COALESCE(book_over4_other, 0) AS over_oth,
        COALESCE(dta_12h_plus, 0) AS waits_12h_plus,
        COALESCE(adm_type1, 0) + COALESCE(adm_type2, 0) + COALESCE(adm_other, 0) AS admissions_via_ae
    FROM nhs_ae_monthly
),
totals AS (
    SELECT *,
        att_t1 + att_t2 + att_oth     AS attendances,
        over_t1 + over_t2 + over_oth  AS over_4h
    FROM base
)
SELECT
    period_start, org_code, org_name, parent_org,
    attendances,
    over_4h,
    ROUND(100.0 * (1 - over_4h::numeric / NULLIF(attendances, 0)), 1) AS pct_within_4h,
    att_t1 AS type1_attendances,
    ROUND(100.0 * (1 - over_t1::numeric / NULLIF(att_t1, 0)), 1) AS type1_pct_within_4h,
    admissions_via_ae,
    waits_12h_plus
FROM totals
WHERE attendances > 0;
"""

CHECK_SQL = """
SELECT period_start,
       COUNT(*) AS providers,
       SUM(attendances) AS attendances,
       ROUND(100.0 * (1 - SUM(over_4h)::numeric / SUM(attendances)), 1) AS national_pct_within_4h
FROM nhs_ae_gold
GROUP BY period_start
ORDER BY period_start DESC
LIMIT 3;
"""


def build_gold(db_url):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    cur.execute(GOLD_SQL)

    cur.execute("SELECT COUNT(*) FROM nhs_ae_gold")
    total_rows = cur.fetchone()[0]
    cur.execute(
        "SELECT COUNT(*) FROM (SELECT 1 FROM nhs_ae_gold "
        "GROUP BY period_start, org_code HAVING COUNT(*) > 1) d"
    )
    duplicates = cur.fetchone()[0]
    print(f"nhs_ae_gold: {total_rows} rows, {duplicates} duplicate (month, trust) keys")

    cur.execute(CHECK_SQL)
    for period_start, providers, attendances, pct in cur.fetchall():
        print(f"{period_start:%Y-%m}: {providers} trusts, {attendances:,} attendances, {pct}% within 4h")

    conn.commit()
    cur.close()
    conn.close()


if __name__ == "__main__":
    load_dotenv()
    build_gold(os.getenv("DB_URL"))