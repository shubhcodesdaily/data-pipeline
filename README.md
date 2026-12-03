# Olist Data Pipeline

[![tests](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml/badge.svg)](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yml)

Turns raw e-commerce orders and live exchange rates into one analytics-ready table, where every order item has a delivery status and a USD price, and every bad row is quarantined rather than lost.

**Built with:** Python · DuckDB · PostgreSQL · Parquet · pytest ·Orchestration ·GitHub Actions(CI/CD) ·Analytical Query Table

## Highlights

- **22x faster loads.** Cut a 245k-row load from 186s to 8.3s by replacing row-by-row inserts with batched inserts.
- **43% smaller storage.** Parquet output is 25.4 MB against 44.5 MB of CSV.
- **36% faster queries.** Moving joins into the transform cut a common revenue query from 0.88s to 0.57s (median of three runs).
- **Data quality with an audit trail.** 12 named rules, results stored per run, and failing rows quarantined in a `rejects` table with a run ID.
- **Two real sources.** Historical CSVs loaded into PostgreSQL, and a live API with retries, backoff and raw archiving.
- **Tested on every push.** Eight unit tests run on GitHub Actions, on a clean machine, on every change.

## What it produces

`orders_enriched` has one row per order item, with the customer's location, the product's English category, a delivery status (delivered, in progress, or not fulfilled), and the price converted to USD on the purchase date, matched to the nearest earlier exchange rate. All 112,650 items convert, with none missing.



## Analytical outputs

Answered from the gold table `orders_enriched` (delivered items, revenue in USD).

<table>
<tr><th>Business question</th><th>Result</th><th>SQL</th></tr>

<tr>
<td><b>1. Where does revenue come from?</b></td>
<td>São Paulo: <b>$1.50M</b>, 42% of items<br>Top 5 states: <b>77%</b> of items</td>
<td><pre lang="sql">SELECT customer_state,
  ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
  ROUND(100.0 * COUNT(*)
    / SUM(COUNT(*)) OVER (), 1) AS pct_items
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state
ORDER BY revenue_usd DESC LIMIT 5;</pre></td>
</tr>

<tr>
<td><b>2. How reliably are orders fulfilled?</b></td>
<td>Delivered: <b>97.8%</b><br>In progress: 1.7%<br>Not fulfilled: 0.5%</td>
<td><pre lang="sql">SELECT delivery_status, COUNT(*) AS items,
  ROUND(100.0 * COUNT(*)
    / SUM(COUNT(*)) OVER (), 1) AS pct
FROM orders_enriched
GROUP BY delivery_status
ORDER BY items DESC;</pre></td>
</tr>

<tr>
<td><b>3. Where do customers wait longest?</b></td>
<td>Pará: <b>23.7 days</b><br>São Paulo: 8.7 days<br>National: 12.4 days<br><b>2.7x</b> gap</td>
<td><pre lang="sql">SELECT customer_state,
  ROUND(AVG(delivery_days)::numeric, 1) AS avg_days,
  COUNT(*) AS items
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state
HAVING COUNT(*) >= 500  -- exclude small samples
ORDER BY avg_days DESC LIMIT 5;</pre></td>
</tr>

<tr>
<td><b>4. Which categories drive revenue?</b></td>
<td>Health & beauty: <b>$362.5k</b> (9.2%)<br>Top 5 = only <b>40%</b> of revenue<br>Watches earn <b>2x</b> per item vs bed & bath</td>
<td><pre lang="sql">SELECT category,
  ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
  ROUND(100.0 * SUM(price_usd)::numeric
    / SUM(SUM(price_usd)::numeric) OVER (), 1) AS pct_revenue,
  ROUND((SUM(price_usd) / COUNT(*))::numeric, 2) AS avg_per_item
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY category
ORDER BY revenue_usd DESC LIMIT 5;</pre></td>
</tr>

<tr>
<td><b>5. How did revenue grow?</b></td>
<td><b>2.6x</b> year on year<br>(H1 2017 $614.9k → H1 2018 $1.62M)<br>Peak: Nov 2017, <b>+49.5%</b> (Black Friday)</td>
<td><pre lang="sql">WITH monthly AS (
  SELECT DATE_TRUNC('month', purchased_at)::date AS month,
         SUM(price_usd)::numeric AS revenue
  FROM orders_enriched
  WHERE delivery_status = 'delivered'
  GROUP BY 1
), spine AS (  -- one row per month, so LAG never skips a gap
  SELECT generate_series('2017-01-01'::date,
    '2018-06-01'::date, interval '1 month')::date AS month
)
SELECT s.month,
  ROUND(COALESCE(m.revenue, 0), 2) AS revenue_usd,
  ROUND(100.0 * (COALESCE(m.revenue, 0)
    - LAG(COALESCE(m.revenue, 0)) OVER (ORDER BY s.month))
    / NULLIF(LAG(COALESCE(m.revenue, 0))
      OVER (ORDER BY s.month), 0), 1) AS mom_growth_pct
FROM spine s
LEFT JOIN monthly m ON m.month = s.month
ORDER BY s.month;</pre></td>
</tr>
</table>

## Architecture

The pipeline follows a bronze, silver, gold layering:

- **Bronze (raw):** Olist CSV files in `data/raw`, and the untouched Frankfurter JSON response.
- **Silver (clean):** Five typed Olist tables in PostgreSQL, and the flattened `exchange_rates` table. Quality rules run here.
- **Gold (analytics):** `orders_enriched`, one row per order item, with customer, product, delivery status and USD price.

Rejected rows are quarantined in a `rejects` table with the rule name and run ID. Results are kept per run in `dq_results`.

## Sources

**Olist historical CSV.** Nine files, of which five are loaded. Each table is defined in `config/olist.yaml`, so adding a dataset means adding a config, not changing code.

**Frankfurter exchange-rate API.** Daily rates for 2016 to 2018, fetched in one range request with timeouts and retries with exponential backoff. The raw response is archived before flattening, giving 27,113 rate rows.

## Design decisions

- **Config-driven ingestion:** the loader is fixed, and each dataset is described in YAML.
- **Batched inserts:** `execute_values` sends rows in batches of 5,000.
- **Transactional loads:** each load runs inside one transaction, so a failure leaves no partial data.
- **Quarantine, not drop:** bad rows go to `rejects` with their rule name, so nothing is silently lost.
- **Local full-data checks, CI unit tests:** fast, isolated tests run on every push. Full-data validation runs locally, since the dataset is too large to keep in the repository.
- **DuckDB, not Spark:** at this data size, a single-machine engine is faster and simpler. Spark becomes the right choice at much larger scale.

## Reproduce locally

Requires Python 3.12, Docker, and a `.env` file with `DB_URL`. Copy `.env.example` to `.env` and fill in your values.

1. Start PostgreSQL: `docker run --name olist-db -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=olist -p 5432:5432 -d postgres:16`
2. Install dependencies: `pip install -r requirements.txt`
3. Create the schema: `docker exec -i olist-db psql -U postgres -d olist < schema.sql`
4. Load Olist CSVs: `python -m sources.csv_source`
5. Fetch and load exchange rates: `python -m sources.frankfurter_source`
6. Build the enriched table: `python -m pipeline.transform`
7. Run data quality checks: `python -m pipeline.run_quality`
8. Export clean tables to Parquet: `python -m pipeline.export_parquet`
9. Run tests: `python -m pytest -v`

## Limitations and next steps

- Every run is a full reload. An incremental load using a timestamp watermark is the next step.
- Orchestration is manual. A scheduler such as cron or Airflow would run the steps automatically.
- The quality rules and the transform are specific to Olist. Moving them into config would make the pipeline reusable across datasets.
- Timings are from single-machine runs on a 2.3 GHz Intel MacBook.
- Kafka streaming is not implemented.
