# Config-driven data pipeline: e-commerce and NHS A&E

[![tests](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml/badge.svg)](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml)

## Tech stack: Python, SQL, PostgreSQL, Docker, pandas, Parquet, YAML-driven config, pytest, GitHub Actions CI, Gmail SMTP alerting, and Apache Airflow for scheduling (coming next) 

A Python and PostgreSQL pipeline that loads, checks, models and monitors data from **two unrelated sources** with the same code: Brazilian e-commerce orders (Olist plus a live exchange-rate API) and **NHS England A&E waiting times**, downloaded from NHS England's monthly publication. Adding a dataset means writing a YAML file, not new loading code.

The NHS side reconciles to the published figure: my October 2026 national four-hour performance is **73.97%, against 74.0% published by NHS England**.

## The problems it solves, and what came out

### Olist e-commerce: can the orders be trusted, and what do they say?

**Problem.** Orders, items, products and customers arrive as separate CSV files, prices are in Brazilian reais, and nothing says whether a rerun would double count. Before anyone can ask business questions, the data needs to be loaded safely, checked, converted to one currency and joined into one table.

**What the pipeline does.** It loads the five files, fetches daily exchange rates from an API, runs 16 quality rules, and builds `orders_enriched`: one row per order item with delivery days and the US dollar price.

**Result.** 344,554 rows load in 8.3 s (186.2 s before batching), the gold table has 112,650 rows and 0 duplicate keys, and rerunning adds 0 rows. The clean table answers real questions:

- São Paulo state is the biggest market: $1.50M, 42% of items sold.
- Delivery is slow and uneven: Pará averages 23.7 days against 8.7 in São Paulo and 12.4 nationally.
- Top category is health_beauty: $362,545.54, 9.2% of revenue.
- Revenue grew from $614.9k in H1 2017 to $1.62M in H1 2018, with November 2017 up 49.5%.

### NHS England A&E: is the four-hour standard being met, and where is it not?

**Problem.** NHS England publishes A&E performance as one CSV per month, with revisions and a TOTAL row inside each file. Analysts need a single trusted table across months, and a way to see which trusts are furthest from the target: 95% seen within four hours as the standard, and at least 82% by March 2027 as the planning target.

**What the pipeline does.** It downloads new months automatically, validates each file (the TOTAL row must equal the sum of the trusts), loads them idempotently, runs 8 quality rules, builds `nhs_ae_gold` (one row per trust per month) and projects the next three months.

**Result.**

- 38 months loaded (October 2023 to November 2026), 0 duplicate trust-months in the gold table.
- National performance for October 2026 is **73.97%, against 74.0% published by NHS England**, so the numbers can be trusted.
- From the October data, **114 of 120 acute trusts are forecast to stay below 82%** for November 2026. The forecast is a "repeat last month" baseline, which beat three seasonal methods in backtesting; its average error is 2.06 points one month ahead.
- A missing month, a half-empty file or stale data now stops the run and sends an email, instead of quietly producing wrong numbers.

### What both share

Same loader pattern, same quality runner, same watermark module, driven by one YAML file per dataset. The second dataset needed configuration and a gold query, not a new pipeline. That is the point of the project.

## Business questions answered from the Olist gold table

Five questions, answered with SQL against `orders_enriched` (delivered items, revenue in US dollars).

| # | Business question | Result |
|---|---|---|
| 1 | Where does revenue come from? | São Paulo: $1.50M, 42% of items. Top 5 states: 77% of items |
| 2 | How reliably are orders fulfilled? | Delivered 97.8%, in progress 1.7%, not fulfilled 0.5% |
| 3 | Where do customers wait longest? | Pará 23.7 days, São Paulo 8.7, national 12.4 (a 2.7x gap) |
| 4 | Which categories drive revenue? | Health & beauty $362.5k (9.2%). Top 5 are only 40% of revenue. Watches earn 2x per item vs bed & bath |
| 5 | How did revenue grow? | 2.6x year on year (H1 2017 $614.9k to H1 2018 $1.62M). Peak: November 2017, +49.5% |

<details>
<summary>1. Revenue by state</summary>

```sql
SELECT customer_state,
  ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
  ROUND(100.0 * COUNT(*)
    / SUM(COUNT(*)) OVER (), 1) AS pct_items
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state
ORDER BY revenue_usd DESC LIMIT 5;
```
</details>

<details>
<summary>2. Fulfilment reliability</summary>

```sql
SELECT delivery_status, COUNT(*) AS items,
  ROUND(100.0 * COUNT(*)
    / SUM(COUNT(*)) OVER (), 1) AS pct
FROM orders_enriched
GROUP BY delivery_status
ORDER BY items DESC;
```
</details>

<details>
<summary>3. Longest delivery times</summary>

```sql
SELECT customer_state,
  ROUND(AVG(delivery_days)::numeric, 1) AS avg_days,
  COUNT(*) AS items
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state
HAVING COUNT(*) >= 500  -- exclude small samples
ORDER BY avg_days DESC LIMIT 5;
```
</details>

<details>
<summary>4. Revenue by category</summary>

```sql
SELECT category,
  ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
  ROUND(100.0 * SUM(price_usd)::numeric
    / SUM(SUM(price_usd)::numeric) OVER (), 1) AS pct_revenue,
  ROUND((SUM(price_usd) / COUNT(*))::numeric, 2) AS avg_per_item
FROM orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY category
ORDER BY revenue_usd DESC LIMIT 5;
```
</details>

<details>
<summary>5. Month-on-month growth</summary>

```sql
WITH monthly AS (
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
ORDER BY s.month;
```
</details>

## What it shows

| Skill | Where to look |
|---|---|
| Incremental, idempotent loads | Watermark table. Data and watermark are written in one transaction, so a failed run cannot mark data as loaded |
| Config-driven design | `config/olist.yaml`, `config/nhs_ae.yaml`: tables, column mappings and quality rules |
| Data quality as a gate | 24 named SQL rules, severity and rejected-% limits, bad rows quarantined with a run ID, run stops on breach |
| Monitoring | Run log tables, failure emails, one-command health report |
| Defensive ingestion | Files validated before the database is touched; NHS TOTAL rows reconciled to the sum of trusts |
| Automatic NHS updates | Fetcher finds and downloads only months newer than the database, with retries and clear errors |
| Honest analysis | Forecast backtested against a naive baseline; the baseline won, and the pipeline ships it |
| Testing and CI | 24 offline tests run in GitHub Actions on every push |

## Architecture

```mermaid
flowchart LR
    A[Olist CSVs] --> B
    C[Frankfurter FX API] --> B
    D[NHS England monthly CSVs<br/>auto-fetched] --> B
    B[Load: validate, then<br/>idempotent insert + watermark] --> E[(PostgreSQL<br/>bronze tables)]
    E --> F{Quality gate<br/>24 SQL rules}
    F -- breach --> G[Stop run<br/>email alert]
    F -- pass --> H[Gold tables<br/>orders_enriched<br/>nhs_ae_gold]
    H --> I[Parquet export]
    H --> J[NHS outlook<br/>nhs_ae_forecast]
    B -.-> K[(Run log<br/>pipeline_runs)]
    F -.-> L[(dq_results<br/>rejects)]
    K --> M[Health report]
    L --> M
```

Layers: **bronze** (raw as loaded) → **checked by the gate** → **gold** (built for questions). The Olist gold table is `orders_enriched` (one row per order item, with delivery days and the US dollar price). The NHS gold table is `nhs_ae_gold` (one row per trust per month).

```
config/      YAML per dataset: tables, column mappings, quality rules
sources/     Loaders: Olist CSVs, FX API, NHS files, NHS fetcher
pipeline/    Quality gate, run log, alerts, gold builds, forecast, health report, run_all
tests/       Offline unit tests (run in CI)
```

## Results (measured on my 2.3 GHz Intel MacBook, PostgreSQL 16 in Docker)

| What | Result |
|---|---|
| Olist rows loaded | 344,554 across 5 tables |
| Load time | **186.2 s → 8.3 s (about 22x faster)** by replacing row-by-row inserts with 5,000-row batches |
| Storage | 44.5 MB of CSV → 25.4 MB of Parquet (43% smaller) |
| Full Olist run (load, FX, quality, gold, Parquet) | 14.2 s warm |
| Incremental proof | Orders replay loaded 51,156 then 61,494 rows (112,650 in total), then **0** on rerun. FX fetch added 64,530 rows, then 0 |
| Gold table | 112,650 rows, 0 duplicate keys. Delivery status 110,189 / 1,912 / 549 adds up to the total |
| NHS data | 38 monthly files, October 2023 to November 2026, 191 providers in the newest month |
| NHS reconciliation | October 2026: 73.97% computed vs 74.0% published (Type 1: 60.15% vs 60.1%). Booked attendances 77,118, matching NHS England's commentary |
| Full NHS run (load, gate, gold, outlook) | 38.3 s |

Numbers are relative gains on a laptop, not production capacity.

## Data quality gate

Each rule is a SQL query that returns the rows that should not exist, defined in YAML with a severity and a maximum rejected percentage:

```yaml
- name: nhs_data_fresh            # fails if the newest month is more than 4 months old
  sql: >-
    SELECT MAX(period_start) AS latest_month FROM {table}
    HAVING MAX(period_start) < CURRENT_DATE - INTERVAL '4 months'
```

Per rule, the runner counts rejected rows, writes pass / warn / fail to `dq_results`, and copies the bad rows to `rejects` with the run ID. A rule over its limit stops the pipeline before any gold table is rebuilt, and sends an email.

Rules cover validity (non-negative counts, parsed periods), consistency (over-4-hours never above attendances), uniqueness (one row per trust per month), and for NHS also **completeness** (no missing months between first and last), **volume** (number of trusts within 10% of the previous six-month average) and **freshness** (newest month not older than 4 months).

I proved the gate can fail, not only pass: I injected a bad NHS row, the run stopped at "Run NHS quality checks", an alert email arrived, and a clean rerun passed. The completeness rule exists because a missing February 2024 file once silently shortened my backtest.

## Monitoring

- **Run log:** every run writes `pipeline_runs` and `pipeline_step_runs` (status, duration, failed step, last output lines).
- **Alerts:** a failed run emails the failing step and its last output (SMTP; credentials only in a git-ignored `.env`).
- **Health report:** `python3 -m pipeline.health` prints the last 10 runs, success rate and last success per pipeline, average step durations, NHS data freshness, and recent rule failures.

## NHS A&E: handling real data

- The period label (`MSitAE-OCTOBER-2026`) is parsed into a date.
- Each file's **TOTAL row must equal the sum of the trusts**, then it is dropped so sums do not double count.
- A revised file spelled its total row differently; the loader now matches it case-insensitively and names the exact file when something is wrong.
- All files are read and validated **before** the database is touched.
- `python3 -m sources.nhs_fetch` reads NHS England's financial-year page, finds monthly CSVs newer than the database, and downloads them with retries, timeouts, a check that the file is really a CSV, and an explicit failure if the page layout changes.

## NHS outlook (and an honest result)

`nhs_ae_forecast` flags which acute trusts are expected to stay below the 82% planning target for the next three months. I backtested four methods over 22 months for 120 acute trusts. **The seasonal methods did not beat "repeat last month"**, so the pipeline ships the simple baseline with its measured error:

| Horizon | Average error | Below-82% flag correct | "Everyone is below" would be |
|---|---|---|---|
| 1 month | 2.06 points | 96.5% | 92.4% |
| 2 months | 2.71 points | 95.6% | 92.2% |
| 3 months | 3.08 points | 94.2% | 92.0% |

Headline from the October 2026 data: **114 of 120 acute trusts are forecast to remain below 82% for November 2026.** This is a baseline projection, not a clinical or operational prediction.

## Run it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker run --name olist-db -e POSTGRES_PASSWORD=<choose one> -e POSTGRES_DB=olist -p 5432:5432 -d postgres:16
cp .env.example .env        # set DB_URL (and optionally the ALERT_EMAIL_* values)

python3 -m pipeline.run_all olist       # needs the Olist CSVs in the folder named in config/olist.yaml
python3 -m sources.nhs_fetch            # download new NHS months
python3 -m pipeline.run_all nhs_ae      # load, quality gate, gold table, outlook
python3 -m pipeline.health              # health report

python3 -m pytest tests/test_unit.py tests/test_gate.py tests/test_health.py tests/test_fetch.py -v
```

## Every number used in this project

All figures come from my own runs unless a source is named. Performance figures are from a 2.3 GHz Intel MacBook with PostgreSQL 16 in Docker.

### Olist data and gold table

| Statistic | Value |
|---|---|
| Total rows loaded | 344,554 |
| Customers / orders / order items / products / category translations | 99,441 / 99,441 / 112,650 / 32,951 / 71 |
| Gold table `orders_enriched` | 112,650 rows, 0 duplicate keys |
| Delivery status: delivered / in progress / not fulfilled | 110,189 / 1,912 / 549 (sum 112,650) |
| Biggest market | São Paulo state: $1.50M, 42% of items sold |
| Average delivery time | Pará 23.7 days, São Paulo 8.7, national 12.4 |
| Top category | health_beauty: $362,545.54, 9.2% of revenue |
| Revenue growth | H1 2017 $614.9k to H1 2018 $1.62M; November 2017 up 49.5% |

### Speed, size and incremental loading

| Statistic | Value |
|---|---|
| Load time | 186.2 s to 8.3 s (about 22x faster), 5,000-row batches instead of row by row |
| Query time | 0.882 s to 0.567 s (about 36% faster), median of 3 runs |
| Storage | 44.5 MB CSV to 25.4 MB Parquet (about 43% smaller) |
| Full Olist run | 14.2 s warm |
| Orders incremental replay | 51,156 rows, then 61,494 (sum 112,650), then 0 |
| FX rates | 27,113 rows first, then 64,530 added by the incremental fetch, then 0 |

### Data quality and tests

| Statistic | Value |
|---|---|
| Rules | 24 in total: 13 Olist, 3 FX, 8 NHS |
| Rule test | 3 FX rules caught an injected bad row; an injected bad NHS row stopped the run and sent an email |
| Offline tests in CI | 24 (8 unit, 7 quality gate, 4 health report, 5 fetcher) |

### NHS England A&E

| Statistic | Value |
|---|---|
| Months loaded | 38, October 2023 to November 2026 |
| Provider rows | 7,299 through October 2026, plus 191 for November 2026 |
| Gold table `nhs_ae_gold` | 6,942 trust-month rows through October 2026, 0 duplicate keys; 182 trusts per month in gold, 191 raw providers in October 2026 |
| National performance within 4 hours | October 2026 74.0%, September 74.4%, August 75.1% |
| Reconciliation to NHS England | All types 73.97% vs 74.0% published; Type 1 60.15% vs 60.1%; booked attendances 77,118 matches the commentary |
| Targets (source: NHS Providers) | 95% standard; at least 82% by March 2027 (up from 78%); 85% by March 2029 |
| Full NHS run | 38.3 s (the outlook step takes 36.5 s of it) |

### NHS forecast backtest (120 acute trusts, "repeat last month" baseline)

| Horizon | Months tested | Average error, baseline | Best seasonal method | Below-82% flag correct | "Everyone below" would be |
|---|---|---|---|---|---|
| 1 month | 22 | 2.06 points | damped 2.21 | 96.5% | 92.4% |
| 2 months | 21 | 2.71 points | damped 2.80 | 95.6% | 92.2% |
| 3 months | 20 | 3.08 points | damped 3.06 (a tie) | 94.2% | 92.0% |

At one month ahead the other two seasonal methods scored 2.82 and 2.94. The baseline was the best method in 19 of 22 months.

### NHS outlook (from October 2026 data)

| Statistic | Value |
|---|---|
| Acute trusts forecast below 82% | 114 of 120 for November 2026, 114 for December 2026, 113 for January 2027 |
| Furthest from target (forecast) | East Cheshire 47.9%, Airedale 48.6%, Wirral 51.6% |

## Limits, stated plainly

- **Runs on demand.** Scheduling with Airflow is the next step; today a person runs the commands.
- **Local only.** PostgreSQL in Docker. An S3 + Athena layer is planned.
- **Watermark limit.** A normal run skips months at or before the watermark. NHS republishes revised months, so picking up a revision needs `python3 -m sources.nhs_source --force` (safe: each month is deleted and re-inserted in one transaction).
- **Gold SQL is per dataset.** Loading and quality are config-driven; business logic stays in SQL per sector, on purpose.
- **Batch only.** No streaming.
- **Data.** Olist is a public dataset. NHS A&E monthly statistics are published aggregate counts per trust, with no patient-level data.

## Data sources

[Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle) · [Frankfurter exchange-rate API](https://frankfurter.dev) · [NHS England A&E Attendances and Emergency Admissions](https://www.england.nhs.uk/statistics/statistical-work-areas/ae-waiting-times-and-activity/)
