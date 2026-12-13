import os
from tkinter import CASCADE

import psycopg2
from dotenv import load_dotenv

TARGET = 82  # NHS planning target: % within 4 hours by March 2027

# The candidate methods. Each is a column of the "cand" table below.
METHODS = {
    "naive": "Same as last month",
    "seasonal_trend": "Same month last year + recent year-on-year trend",
    "seasonal_change": "This month + last year's change over the same period",
    "damped": "This month + half of last year's change",
}

# Only acute trusts (Type 1 / major A&E activity in the latest month) are forecast.
BASE_CTES = """
latest AS (SELECT MAX(period_start) AS max_p FROM nhs_ae_gold),
acute AS (
    SELECT org_code FROM nhs_ae_gold, latest
    WHERE period_start = latest.max_p AND type1_attendances > 0
),
g AS (
    SELECT cur.period_start, cur.org_code, cur.org_name,
           cur.pct_within_4h AS pct,
           cur.pct_within_4h - prev.pct_within_4h AS yoy_diff
    FROM nhs_ae_gold cur
    LEFT JOIN nhs_ae_gold prev
           ON prev.org_code = cur.org_code
          AND prev.period_start = cur.period_start - INTERVAL '12 months'
    WHERE cur.org_code IN (SELECT org_code FROM acute)
),
trend_at AS (
    SELECT a.org_code, a.period_start AS origin,
           AVG(b.yoy_diff) AS trend, COUNT(b.yoy_diff) AS n
    FROM g a
    JOIN g b ON b.org_code = a.org_code
            AND b.period_start BETWEEN a.period_start - INTERVAL '2 months' AND a.period_start
    GROUP BY a.org_code, a.period_start
),
horizon AS (SELECT * FROM (VALUES (1), (2), (3)) AS h(n)),
cand AS (
    SELECT t.org_code, t.origin, h.n AS h,
           CAST(t.origin + h.n * INTERVAL '1 month' AS DATE) AS target_month,
           ly.pct AS last_year_pct,
           cur.pct AS naive,
           ly.pct + t.trend AS seasonal_trend,
           cur.pct + (ly.pct - lyo.pct) AS seasonal_change,
           cur.pct + 0.5 * (ly.pct - lyo.pct) AS damped
    FROM trend_at t
    CROSS JOIN horizon h
    JOIN g cur ON cur.org_code = t.org_code AND cur.period_start = t.origin
    JOIN g ly  ON ly.org_code = t.org_code
              AND ly.period_start = t.origin + h.n * INTERVAL '1 month' - INTERVAL '12 months'
    JOIN g lyo ON lyo.org_code = t.org_code
              AND lyo.period_start = t.origin - INTERVAL '12 months'
    WHERE t.n = 3
)
"""

BACKTEST_SQL = f"""
WITH {BASE_CTES}
SELECT c.h,
       COUNT(DISTINCT c.target_month) AS months,
       COUNT(*) AS trust_months,
       AVG(ABS(c.naive - a.pct)) AS naive,
       AVG(ABS(c.seasonal_trend - a.pct)) AS seasonal_trend,
       AVG(ABS(c.seasonal_change - a.pct)) AS seasonal_change,
       AVG(ABS(c.damped - a.pct)) AS damped
FROM cand c
JOIN g a ON a.org_code = c.org_code AND a.period_start = c.target_month
GROUP BY c.h
ORDER BY c.h
"""


def flag_accuracy_sql(method, h):
    # method comes from the fixed METHODS list above, never from user input
    return f"""
WITH {BASE_CTES}
SELECT
  ROUND(CAST(100.0 * AVG(CASE WHEN (c.{method} < {TARGET}) = (a.pct < {TARGET})
                              THEN 1 ELSE 0 END) AS NUMERIC), 1) AS model_accuracy,
  ROUND(CAST(100.0 * AVG(CASE WHEN a.pct < {TARGET} THEN 1 ELSE 0 END) AS NUMERIC), 1)
      AS always_below_accuracy
FROM cand c
JOIN g a ON a.org_code = c.org_code AND a.period_start = c.target_month
WHERE c.h = {int(h)}
"""


def forecast_sql(best_by_horizon):
    """best_by_horizon: {1: 'naive', 2: 'damped', 3: ...} - names come from METHODS."""
    value = "CASE c.h " + " ".join(
        f"WHEN {int(h)} THEN c.{m}" for h, m in best_by_horizon.items()) + " END"
    label = "CASE c.h " + " ".join(
        f"WHEN {int(h)} THEN '{m}'" for h, m in best_by_horizon.items()) + " END"
    return f"""
CREATE TABLE nhs_ae_forecast AS
WITH {BASE_CTES}
SELECT
    c.org_code,
    x.org_name,
    c.target_month AS forecast_month,
    c.h AS months_ahead,
    ROUND(CAST(LEAST(100, GREATEST(0, {value})) AS NUMERIC), 1) AS forecast_pct,
    c.last_year_pct AS same_month_last_year_pct,
    {label} AS method,
    {TARGET} AS target_pct,
    ({value}) < {TARGET} AS below_target
FROM cand c
JOIN latest ON c.origin = latest.max_p
JOIN (SELECT org_code, MAX(org_name) AS org_name FROM g GROUP BY org_code) x
  ON x.org_code = c.org_code
"""


def run(cur):
    cur.execute(BACKTEST_SQL)
    rows = cur.fetchall()
    names = list(METHODS)
    print("Backtest by horizon: average error in percentage points (lower is better)")
    print("months ahead  months tested  " + "  ".join(f"{n:>15}" for n in names))
    best = {}
    for h, months, _trust_months, *maes in rows:
        maes = [float(m) for m in maes]
        print(f"{h:>12}  {months:>13}  " + "  ".join(f"{m:>15.2f}" for m in maes))
        best[h] = names[maes.index(min(maes))]

    print()
    for h, months, _tm, *maes in rows:
        m = best[h]
        naive_err = float(maes[0])
        err = float(maes[names.index(m)])
        cur.execute(flag_accuracy_sql(m, h))
        model_acc, base_acc = cur.fetchone()
        print(f"{h} month(s) ahead: best = {m} ({METHODS[m]}), error {err:.2f} "
              f"vs {naive_err:.2f} for 'same as last month'; "
              f"above/below {TARGET}% right {model_acc}% of the time "
              f"('everyone below target' scores {base_acc}%)")

    cur.execute("DROP TABLE IF EXISTS nhs_ae_forecast CASCADE")
    cur.execute(forecast_sql(best))

    cur.execute(
        "SELECT forecast_month, MAX(method), COUNT(*), "
        "SUM(CASE WHEN below_target THEN 1 ELSE 0 END) "
        "FROM nhs_ae_forecast GROUP BY forecast_month ORDER BY forecast_month"
    )
    print(f"\nForecast: acute trusts expected below the {TARGET}% target")
    for month, method, trusts, below in cur.fetchall():
        print(f"{month:%Y-%m} ({method}): {below} of {trusts} trusts")

    cur.execute(
        "SELECT org_name, forecast_pct, same_month_last_year_pct FROM nhs_ae_forecast "
        "WHERE months_ahead = 1 ORDER BY forecast_pct LIMIT 10"
    )
    print("\nLowest 10 forecasts for next month (trust, forecast %, same month last year %)")
    for name, fc, ly in cur.fetchall():
        print(f"{name[:48]:<48} {fc:>5} {ly:>5}")


def main(db_url):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    run(cur)
    conn.commit()
    cur.close()
    conn.close()


if __name__ == "__main__":
    load_dotenv()
    main(os.getenv("DB_URL"))