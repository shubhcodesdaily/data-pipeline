# Olist Data Pipeline

[![tests](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml/badge.svg)](https://github.com/shubhcodesdaily/data-pipeline/actions/workflows/tests.yaml)

> Messy, multi-source e-commerce data in. A trusted, analytics-ready table out, with every rejected row accounted for.

This pipeline takes **344,554 rows** of real Brazilian marketplace data (Olist) and a **live exchange-rate API**, validates every row against named quality rules, and produces one gold table where each order item has a delivery status and a USD price. Bad rows are never silently dropped: they're quarantined with the rule they broke and the run that caught them.

**Built with:** Python · SQL · DuckDB · PostgreSQL · Docker · Parquet · pytest · GitHub Actions (CI/CD) ·Orchestration · Analytical Table

---

## At a glance

| | Result | How it was achieved |
|---|---|---|
| ⚡ **Load speed** | **186s → 8.3s (22x faster)** for 344,554 rows | Replaced row-by-row inserts with batched `execute_values` after profiling showed the load ran at 14% CPU, waiting on round trips |
| 🔍 **Query speed** | **0.88s → 0.57s (36% faster)**, median of 3 runs | Moved five-table joins into a pre-built gold table |
| 💾 **Storage** | **44.5 MB → 25.4 MB (43% smaller)** | Columnar Parquet export of the clean layer |
| ✅ **Data quality** | **13 named rules**, 0 rows rejected on clean data | Completeness, uniqueness, validity and referential checks, proven by injecting a bad row |
| 🔁 **Orchestration** | **Full pipeline in 14.2s**, one command | Runner executes each step in order and stops at the first failure |
| 🧪 **Testing** | **8 unit tests on every push**, plus 4 full-data tests | Offline tests in CI; integration tests run against the real database |

All timings measured on a 2.3 GHz Intel MacBook with PostgreSQL 16 in Docker.

---

## Why I built this

Most data problems aren't about writing a query. They're about whether you can **trust** the data behind it.

A marketplace keeps orders, customers and products in separate files, with errors mixed in: missing IDs, impossible prices, orphaned records. Load that straight into a dashboard and the numbers can be wrong, with no way to tell which rows caused it.

I wanted to build the part that comes before the dashboard: a pipeline that loads data repeatably, checks it rule by rule, keeps an audit trail of what it rejected, and only then hands analysts a clean table.

---

## Architecture

```mermaid
flowchart LR
    A[Olist CSVs<br/>5 tables] --> B[(PostgreSQL<br/>raw tables)]
    C[Frankfurter API<br/>daily FX rates] --> D[Raw JSON<br/>archive] --> E[(exchange_rates)]
    B --> F{13 quality<br/>rules}
    F -- pass --> G[(orders_enriched<br/>gold table)]
    F -- fail --> H[(rejects<br/>+ run_id)]
    F --> I[(dq_results<br/>per run)]
    E --> G
    G --> J[Parquet export]
```

| Layer | Contents | Purpose |
|---|---|---|
| **Bronze** (raw) | Olist CSVs, untouched Frankfurter JSON | Reprocess anytime without re-downloading |
| **Silver** (clean) | 5 typed Olist tables, `exchange_rates` (27,113 rows) | Quality rules run here |
| **Gold** (analytics) | `orders_enriched` (112,650 rows, 0 duplicate keys) | One row per order item, ready for analysts |

---

## Analytical outputs

Five business questions, answered from the gold table (delivered items, revenue in USD).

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

### What I'd recommend to the business

The data points to actions, not just observations:

1. **Fix speed, not reliability.** 97.8% of items already arrive, but Pará customers wait 2.7x longer than São Paulo's. A regional carrier or fulfilment partner in the North and North-East would likely do more for customer experience than further work on fulfilment rates.
2. **Protect the core, grow beyond it.** São Paulo drives 42% of volume. That's a strength and a concentration risk. The fastest-growing opportunity is likely in under-served regions, once delivery times improve.
3. **Plan for November.** Black Friday lifted revenue 49.5% in one month, followed by a 27% drop. Warehouse and carrier capacity should be booked ahead of Q4.
4. **Use category economics in marketing.** Watches & gifts earns about $59 per item against $28 for bed, bath & table. Campaigns that optimise for revenue per order should weight high-value categories, not just volume.

*These are hypotheses from historical data, to be tested before acting on them.*

### Data decisions worth noting

- **Small samples excluded.** Without a minimum of 500 items, Roraima tops the delivery-time ranking on a handful of orders.
- **A hidden gap caught.** My first growth query used `LAG` directly, which compares with the previous *row*, not the previous *month*. November 2016 had no data, so it was silently skipped. A calendar spine (`generate_series`) fixed it.
- **2016 excluded from growth.** Trading was too sparse (under $13k across three months), producing meaningless growth figures above 30,000%.
- **Recent months may be understated.** Orders near the dataset's cut-off are less likely to have reached "delivered" status.

---

## Engineering decisions

| Decision | Why | Trade-off |
|---|---|---|
| **Config-driven ingestion** | A new dataset needs a YAML file, not new code | Rules and transforms are still Olist-specific (see roadmap) |
| **Batched inserts** (`execute_values`, 5,000 rows) | Cut load time 22x by removing per-row round trips | Larger batches use more memory |
| **Transactional loads** | A failure mid-load rolls back everything, so no partial data | Tables are briefly unavailable during a full reload |
| **Quarantine, don't drop** | Bad rows stay inspectable and reprocessable, with rule name and run ID | Extra storage for rejects |
| **No foreign keys in the raw layer** | Loads don't depend on table order; integrity is enforced by quality rules instead | The database won't block an orphan row, the rules report it |
| **Raw API archive before flattening** | Reprocess without calling the API again, which protects against rate limits and parsing bugs | Extra disk space |
| **Nearest prior exchange rate** | Weekend and holiday orders still get a valid rate | A Saturday order uses Friday's rate |
| **DuckDB, not Spark** | At ~345k rows, a single-machine engine is faster and simpler | Spark becomes the right choice when data outgrows one machine |
| **Secrets in `.env`, not code** | The database URL never reaches GitHub; CI uses GitHub Secrets | Each environment needs its own `.env` |

---

## Testing and CI/CD

Two kinds of tests, each answering a different question:

| Type | What it checks | Where it runs |
|---|---|---|
| **Unit tests** (8) | Delivery status logic, nearest-rate matching, BRL to USD conversion, API flattening, retry with backoff | GitHub Actions, on every push, on a clean Ubuntu machine |
| **Integration tests** (4) | Row counts match the source, no duplicate grain keys, status logic on real data, bad rows quarantined end to end | Locally, against the full PostgreSQL database |

The full dataset stays out of the repository, so CI runs the fast offline tests while full-data validation runs locally.

**What CI caught:** on its first runs, CI exposed three gaps my laptop hid: a missing `pytest` dependency, a database URL that only existed in my local `.env`, and tests that silently depended on a running database. Fixing them is why the unit tests are now fully self-contained.

---

## Run it yourself

**Requirements:** Python 3.12, Docker, and a copy of the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in `data/raw/`.

```bash
# 1. Start PostgreSQL
docker run --name olist-db -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=olist -p 5432:5432 -d postgres:16

# 2. Set up the environment
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # then set DB_URL

# 3. Create the schema
docker exec -i olist-db psql -U postgres -d olist < schema.sql

# 4. Run the whole pipeline (load, fetch rates, transform, quality checks, Parquet export)
python3 -m pipeline.run_all

# 5. Run the tests
python3 -m pytest tests/test_unit.py -v      # fast, offline
python3 -m pytest -v                         # includes full-data checks
```

---

## Project structure

```
data-pipeline/
├── config/olist.yaml            # dataset definition: files, tables, paths
├── sources/
│   ├── csv_source.py            # batched, transactional CSV loader
│   ├── frankfurter_source.py    # API fetch, retries, raw archive, flatten, load
│   └── postgres_source.py       # DuckDB attached to PostgreSQL
├── pipeline/
│   ├── quality.py               # 13 named quality rules
│   ├── run_quality.py           # runs rules, writes dq_results and rejects
│   ├── transform.py             # builds orders_enriched with USD conversion
│   ├── export_parquet.py        # clean tables to Parquet
│   └── run_all.py               # one-command orchestration
├── tests/                       # unit tests (CI) and integration tests (local)
├── .github/workflows/tests.yml  # CI on every push
├── schema.sql
└── .env.example
```

---

## What I learned

- **Measure before optimising.** The load wasn't slow because of Python. A 14% CPU reading showed it was waiting on 345,000 individual database round trips. Batching fixed it.
- **A test that can't fail isn't a test.** The quality rules only proved themselves when I injected a deliberately bad row and watched it get quarantined.
- **Check results, don't trust them.** The `LAG` gap and the small-sample delivery ranking both produced plausible-looking numbers that were wrong.
- **CI is a second opinion.** It found three problems my own machine had been quietly covering for.

---

## Roadmap

- [ ] **Incremental loading** with a timestamp watermark, so runs process only new data instead of a full reload
- [ ] **Incremental API fetch**, requesting only dates after the latest stored rate
- [ ] **Quality rules for `exchange_rates`** (positive rates, no duplicates, BRL and USD present daily)
- [ ] **Config-driven rules and transforms**, then a second dataset from another sector to prove reuse
- [ ] **Scheduling** with cron or Airflow, plus an alert when the rejected rate crosses a threshold

---

*Built by Shubh as a portfolio project. Feedback welcome via issues.*
