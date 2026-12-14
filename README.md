# Config-driven data pipeline: e-commerce and NHS A&E

[![tests](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml/badge.svg)](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml)

**Can the people deciding where to send help trust the numbers?**

This pipeline loads, checks, models and monitors data from two unrelated sources with the same code: **NHS England A&E waiting times** (the main case) and Brazilian e-commerce orders (Olist plus a live exchange-rate API). It runs on a schedule in Airflow, publishes documented gold views behind a read-only analyst role, and copies them to BigQuery. Adding a dataset means writing a YAML file and a gold query, not a new pipeline.

The NHS side reconciles to the published figure: my October 2026 national four-hour performance is **73.97%, against 74.0% published by NHS England**.

## The business problem and the solution

### NHS England A&E: which trusts need help first, and can we trust the data enough to act?

**The problem.** The standard is that 95% of patients are seen within four hours, but performance is far below it, and the planning target is at least 82% by March 2027. Leaders need to know which trusts are furthest from the target. But NHS England publishes one CSV per month, files are revised, each file carries a TOTAL row that double counts if summed, and one missing month can quietly distort every trend. A decision made on wrong numbers sends help to the wrong place.

**The risk if the data is wrong.** Silent errors: a missing month, a half-empty file, a doubled total, or stale data that still looks fine. (A missing February 2024 file once silently shortened my own backtest.)

**The solution.**

| Need | What the pipeline does |
|---|---|
| Always up to date | Finds and downloads only months newer than the database, on a weekly Airflow schedule |
| Safe to rerun | Each month is deleted and re-inserted in one transaction, with a watermark, so a rerun adds 0 rows |
| Stop bad data before it reaches anyone | 8 NHS quality rules (non-negative counts, no missing months, trust count within 10% of the recent average, newest month not older than 4 months). A breach stops the run and sends an email |
| Numbers a decision-maker can believe | Reconciled to NHS England's published figure: 73.97% against 74.0% |
| Answers, not just tables | Gold views show national performance, trusts below target and a three-month outlook |

**The result.**

- 38 months loaded (October 2023 to November 2026), 0 duplicate trust-months in the gold table.
- National performance within four hours: October 2026 74.0%, September 74.4%, August 75.1%.
- From the October data, **114 of 120 acute trusts are forecast to stay below 82%** for November 2026. The forecast is a "repeat last month" baseline, which beat three seasonal methods in backtesting. Its average error is 2.06 points one month ahead.
- A missing month, a half-empty file or stale data now stops the run and sends an email, instead of quietly producing wrong numbers.

### Olist e-commerce: can the orders be trusted, and what do they say?

**The problem.** Orders, items, products and customers arrive as separate CSV files, prices are in Brazilian reais, and nothing says whether a rerun would double count. Before anyone can ask business questions, the data has to be loaded safely, checked, converted to one currency and joined into one table.

**The solution.** The pipeline loads the five files, fetches daily exchange rates from an API, runs 16 quality rules and builds `orders_enriched`: one row per order item with delivery days and the US dollar price.

**The result.** 344,554 rows load in 8.3 s (186.2 s before batching), the gold table has 112,650 rows and 0 duplicate keys, and rerunning adds 0 rows. The clean table answers real questions:

- São Paulo state is the biggest market: $1.50M, 42% of items sold.
- Delivery is slow and uneven: Pará averages 23.7 days against 8.7 in São Paulo and 12.4 nationally.
- Top category is health_beauty: $362,545.54, 9.2% of revenue.
- Revenue grew from $614.9k in H1 2017 to $1.62M in H1 2018, with November 2017 up 49.5%.

Olist is a well-known practice dataset. Its role here is to show that the same design works on a second, unrelated source.

## Reusable and per-dataset

The second dataset needed configuration, a thin source adapter and a gold query, not a new pipeline.

| Reused for every dataset | Written per dataset |
|---|---|
| Quality gate runner and its run log | A YAML config: tables, column mappings and quality rules |
| Watermark and idempotent loading | A thin source adapter (for NHS: the fetcher and file validation) |
| Alerts and the health report | A gold SQL file |
| Airflow DAG helper, gold publishing, BigQuery export | |
| CI | |

## Business questions answered from the NHS gold views

Five questions, answered from the `gold` views (`nhs_ae_national`, `nhs_ae_trusts_below_target`, `nhs_ae_outlook`). Targets: 95% standard, at least 82% by March 2027 (source: NHS Providers).

| # | Business question | Result |
|---|---|---|
| 1 | Is the four-hour standard being met? | No. National performance within four hours was 74.0% in October 2026 (September 74.4%, August 75.1%), against the 95% standard and the 82% target |
| 2 | Can the number be trusted? | It matches the published figures: 73.97% computed vs 74.0% published; Type 1 60.15% vs 60.1%; booked attendances 77,118 match NHS England's commentary |
| 3 | Which trusts are furthest from the target? | `gold.nhs_ae_trusts_below_target` lists the acute trusts below 82% in the latest month and by how many points. In the forecast, the furthest are East Cheshire 47.9%, Airedale 48.6% and Wirral 51.6% |
| 4 | Where is performance heading? | 114 of 120 acute trusts are forecast to stay below 82% in November 2026, 114 in December and 113 in January 2027 |
| 5 | How far can the outlook be trusted? | Average error is 2.06 points one month ahead and 3.08 three months ahead. The below-82% flag is right 96.5% of the time at one month, against 92.4% for "everyone is below" |

<details>
<summary>1. National performance by month (<code>gold.nhs_ae_national</code>)</summary>

```sql
SELECT period_start,
       SUM(attendances) AS attendances,
       SUM(over_4h) AS over_4h,
       ROUND(100.0 * (SUM(attendances) - SUM(over_4h))
             / NULLIF(SUM(attendances), 0), 1) AS pct_within_4h
FROM public.nhs_ae_gold
GROUP BY period_start;
```
</details>

<details>
<summary>3. Acute trusts below the 82% target (<code>gold.nhs_ae_trusts_below_target</code>)</summary>

```sql
SELECT org_code, org_name, period_start, pct_within_4h,
       82 AS target_pct,
       ROUND((82 - pct_within_4h)::numeric, 1) AS points_below_target
FROM public.nhs_ae_gold
WHERE period_start = (SELECT MAX(period_start) FROM public.nhs_ae_gold)
  AND type1_attendances > 0              -- acute trusts only
  AND pct_within_4h < 82;
```
</details>

<details>
<summary>2. Reconciliation to the published figure (<code>nhs_ae_gold</code>)</summary>

```sql
-- Recompute the national four-hour percentage for October 2026 from the gold table,
-- then compare it with NHS England's published 74.0%.
SELECT period_start,
       SUM(attendances) AS attendances,
       ROUND(100.0 * (SUM(attendances) - SUM(over_4h))
             / NULLIF(SUM(attendances), 0), 2) AS computed_pct_within_4h
FROM public.nhs_ae_gold
WHERE period_start = DATE '2026-10-01'
GROUP BY period_start;
-- measured result: 73.97, published: 74.0
```
</details>

<details>
<summary>4. Trusts forecast below the 82% target, by month (<code>gold.nhs_ae_outlook</code>)</summary>

```sql
SELECT forecast_month,
       months_ahead,
       COUNT(*) AS acute_trusts,
       COUNT(*) FILTER (WHERE below_target) AS forecast_below_target
FROM gold.nhs_ae_outlook
GROUP BY forecast_month, months_ahead
ORDER BY forecast_month;
```
</details>

<details>
<summary>5. How the outlook error was measured</summary>

The error figures come from a one-off backtest, not from a table, so there is no query for them. For each of 22 past months I forecast 1, 2 and 3 months ahead for the 120 acute trusts using four methods (repeat last month and three seasonal methods), then compared each forecast with what NHS England later published. "Average error" is the mean absolute gap in percentage points. The "below 82%" flag was scored as right or wrong against the actual figure and compared with a lazy rule that says every trust is below target. The baseline "repeat last month" won, so it is the method the pipeline uses (`method = naive` in the view).
</details>

The outlook (questions 4 and 5) is a baseline projection that repeats the latest month, not a clinical or operational prediction. See "NHS outlook" below.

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
| Orchestration | Airflow 3 in Docker: `nhs_ae_weekly`, `fx_daily` and a manual `olist_manual` DAG, with retries and a health report after each run |
| Serving analysts | A `gold` schema of documented views, and a read-only `analyst` role that can see only that schema |
| Cloud | The gold views are copied to BigQuery, with a row-count check after every load |
| Monitoring | Run log tables, failure emails, one-command health report |
| Defensive ingestion | Files validated before the database is touched; NHS TOTAL rows reconciled to the sum of trusts |
| Honest analysis | Forecast backtested against a naive baseline; the baseline won, and the pipeline ships it |
| Testing and CI | Offline tests run in GitHub Actions on every push |

## Architecture

```mermaid
flowchart LR
    A[Olist CSVs] --> B
    C[Frankfurter FX API] --> B
    D[NHS England monthly CSVs<br/>auto-fetched] --> B
    AF[Airflow<br/>schedules and retries] -.-> B
    B[Load: validate, then<br/>idempotent insert + watermark] --> E[(PostgreSQL<br/>bronze tables)]
    E --> F{Quality gate<br/>24 SQL rules}
    F -- breach --> G[Stop run<br/>email alert]
    F -- pass --> H[Gold tables<br/>orders_enriched<br/>nhs_ae_gold]
    H --> J[NHS outlook<br/>nhs_ae_forecast]
    H --> V[gold schema<br/>10 documented views]
    J --> V
    V --> R[Read-only analyst role]
    V --> BQ[(BigQuery<br/>copy of the gold views)]
    B -.-> K[(Run log<br/>pipeline_runs)]
    F -.-> L[(dq_results<br/>rejects)]
    K --> M[Health report]
    L --> M
```

### Medallion layers

| Layer | What it is | Where it lives |
|---|---|---|
| Bronze | Raw data as loaded, with load metadata | The loaded PostgreSQL tables |
| Checked | Rows that pass the quality gate. Failing rows are quarantined with a run ID, and a breach stops the run | `dq_results` and `rejects` (enforced by the gate, not a separate set of tables) |
| Gold | Tables built for questions, and documented views on top | `orders_enriched`, `nhs_ae_gold`, and the 10 views in the `gold` schema (6 Olist, 4 NHS) |

```
config/      YAML per dataset: tables, column mappings, quality rules
sources/     Loaders: Olist CSVs, FX API, NHS files, NHS fetcher
pipeline/    Quality gate, run log, alerts, gold builds, forecast, health report, gold publishing, BigQuery export, run_all
sql/         Gold views and the analyst role
airflow/     Docker setup and the DAGs
tests/       Offline tests (run in CI)
```

## Airflow

Airflow 3 runs in Docker and calls the same commands you would run by hand (`python -m pipeline.run_all <name>`), then the health report.

| DAG | Schedule | Notes |
|---|---|---|
| `nhs_ae_weekly` | Mondays 06:00, Europe/London | Fetch new months, load, quality gate, gold, outlook, publish views |
| `fx_daily` | Weekdays 17:30 | Fetch exchange rates, quality checks |
| `olist_manual` | Trigger only | Full Olist run |

Each task retries once after 15 minutes, and the health report runs even if the pipeline step fails. I triggered `nhs_ae_weekly` and `fx_daily` and both completed successfully. Scheduled runs happen only while the machine and Docker are on.

## Gold schema and analyst access

Every run finishes by recreating the documented views in the `gold` schema in one transaction, so an analyst never sees a half-built schema. Each view has a comment that states the business question it answers. The `analyst` role is read-only (queries capped at 60 s, 5 connections) and cannot see the raw tables. I tested it: it reads the gold views, gets "permission denied" on a raw table, and cannot create a table. The analyst password is passed on the command line when the role is created and is never saved in a file.

## BigQuery

`python3 -m pipeline.export_bigquery` copies the 10 gold views to a `gold` dataset in BigQuery (EU). Each table is replaced on every load, so a rerun never appends, and the row count is checked after every load. PostgreSQL stays the system of record, so the BigQuery copy can be rebuilt at any time. I checked that `monthly_revenue` in BigQuery matches the PostgreSQL view.

## Results (measured on my 2.3 GHz Intel MacBook, PostgreSQL 16 in Docker)

| What | Result |
|---|---|
| Olist rows loaded | 344,554 across 5 tables |
| Load time | **186.2 s to 8.3 s (about 22x faster)** by replacing row-by-row inserts with 5,000-row batches |
| Storage | 44.5 MB of CSV to 25.4 MB of Parquet (43% smaller) |
| Full Olist run (load, FX, quality, gold, Parquet) | 14.2 s warm |
| Incremental proof | Orders replay loaded 51,156 then 61,494 rows (112,650 in total), then **0** on rerun. FX fetch added 64,530 rows, then 0 |
| Gold table | 112,650 rows, 0 duplicate keys. Delivery status 110,189 / 1,912 / 549 adds up to the total |
| NHS data | 38 monthly files, October 2023 to November 2026, 191 providers in the newest month |
| NHS reconciliation | October 2026: 73.97% computed vs 74.0% published (Type 1: 60.15% vs 60.1%). Booked attendances 77,118, matching NHS England's commentary |
| Full NHS run (load, gate, gold, outlook) | 38.3 s |
| Gold schema and BigQuery | 10 views published, 10 tables exported |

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

I proved the gate can fail, not only pass: I injected a bad NHS row, the run stopped at "Run NHS quality checks", an alert email arrived, and a clean rerun passed.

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
cp .env.example .env        # set DB_URL (and optionally the ALERT_EMAIL_* and BQ_PROJECT values)

python3 -m pipeline.run_all olist       # needs the Olist CSVs in the folder named in config/olist.yaml
python3 -m pipeline.run_all nhs_ae      # fetch new NHS months, load, quality gate, gold, outlook, publish views
python3 -m pipeline.health              # health report

# read-only analyst role (pass the password on the command line, never in a file)
docker exec -i olist-db psql -U postgres -d olist -v analyst_password='<choose one>' < sql/analyst_role.sql

# optional: copy the gold views to BigQuery (needs BQ_PROJECT and a Google login)
python3 -m pipeline.export_bigquery

# optional: Airflow on http://localhost:8080
cp airflow/.env.example airflow/.env    # set PIPELINE_DB_URL to the host.docker.internal form
cd airflow && docker compose up

python3 -m pytest -v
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
| Storage | 44.5 MB CSV to 25.4 MB Parquet (about 43% smaller) |
| Full Olist run | 14.2 s warm |
| Orders incremental replay | 51,156 rows, then 61,494 (sum 112,650), then 0 |
| FX rates | 27,113 rows first, then 64,530 added by the incremental fetch, then 0 |

### Data quality and tests

| Statistic | Value |
|---|---|
| Rules | 24 in total: 13 Olist, 3 FX, 8 NHS |
| Rule test | 3 FX rules caught an injected bad row; an injected bad NHS row stopped the run and sent an email |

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

- **Schedules need the machine on.** Airflow runs locally in Docker, so scheduled runs happen only while the Mac and Docker are running. Cloud hosting is a later step.
- **BigQuery export is a manual command.** It is not yet an Airflow task. The copy lives in a free-trial Google Cloud project, and it can be rebuilt from PostgreSQL with one command.
- **No dashboard in this repo yet.** The gold views are ready for one.
- **Watermark limit.** A normal run skips months at or before the watermark. NHS republishes revised months, so picking up a revision needs `python3 -m sources.nhs_source --force` (safe: each month is deleted and re-inserted in one transaction).
- **Gold SQL is per dataset.** Loading and quality are config-driven; business logic stays in SQL per sector, on purpose.
- **Batch only.** No streaming.

## Data handling

NHS A&E statistics are published aggregate counts per trust, with no patient-level data. Olist is a public dataset. No personal data is processed. Secrets (database password, email credentials) live only in git-ignored `.env` files, and the analyst role can read the gold schema only.

## Data sources

[Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle) · [Frankfurter exchange-rate API](https://frankfurter.dev) · [NHS England A&E Attendances and Emergency Admissions](https://www.england.nhs.uk/statistics/statistical-work-areas/ae-waiting-times-and-activity/)
