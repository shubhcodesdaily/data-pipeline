# Data-pipeline

A config-driven batch ETL pipeline that loads the Olist Brazilian e-commerce dataset into PostgreSQL, validates it with named data quality rules, builds an analytics-ready model, and exports clean Parquet.

Built with Python, SQL, DuckDB, PostgreSQL 16 (Docker), Parquet and pytest.

---

## Architecture

```
data/raw/*.csv
      │   sources/csv_source.py   (config-driven, batched inserts, single transaction)
      ▼
PostgreSQL: customers, orders, order_items, products, category_translation
      │   sources/postgres_source.py   (DuckDB attached to PostgreSQL)
      ▼
pipeline/run_quality.py ──► dq_results  (one row per rule per run, with run_id)
      │                └──► rejects     (failing rows quarantined, with rule name + run_id)
      ▼
pipeline/transform.py ──► orders_enriched  (grain: one row per order item)
      │
      ▼
pipeline/export_parquet.py ──► data/clean/*.parquet  (clean tables only)
```

---

## Progress and measured results

All figures were measured on a 2.3 GHz Intel MacBook Pro, with PostgreSQL 16 running locally in Docker. Query timings are the median of three runs.

### 1. Ingestion

| Table | Rows loaded | Matches source |
|---|---:|:---:|
| customers | 99,441 | ✅ |
| orders | 99,441 | ✅ |
| order_items | 112,650 | ✅ |
| products | 32,951 | ✅ |
| category_translation | 71 | ✅ |
| **Total** | **344,554** | |

- Tables and files are defined in `config/olist.yaml`, so a new dataset needs a new config, not new code.
- Each table is truncated and reloaded inside **one transaction**: a failure rolls back everything, so no partial data is left behind.
- Reruns are idempotent: repeated runs leave identical row counts.

### 2. Load performance

| Version | Method | Wall-clock time |
|---|---|---:|
| Baseline | row-by-row `executemany` | 186.2 s |
| Optimised | batched `execute_values` (5,000 rows per batch) | 8.3 s |

**~22x faster (95.6% less load time)** for 344,554 rows. The baseline ran at 14% CPU, showing the load was dominated by per-row round trips to the database; batching reduced the number of statements from roughly 345,000 to roughly 70. Both versions are preserved as separate commits.

### 3. Data quality

- **13 named rules** covering completeness, uniqueness, validity, referential integrity and consistency.
- Results are persisted to `dq_results` on every run, tagged with a `run_id`, giving a queryable history.
- Failing rows are **quarantined** in `rejects` with the rule name and `run_id`, never silently dropped. `rejects` and `dq_results` are excluded from analyst-facing output.
- Current result on the Olist data: **13/13 rules pass, 0 rows rejected**, and 0 purchase dates outside the expected 2016 to 2018 range.
- **Verified the rules catch bad data:** an injected order item with a negative price and a non-existent product was caught by both expected rules (`order_items_price_non_negative`, `order_items_orphan_product`). This is now an automated end-to-end test.

### 4. Transformation

`orders_enriched` joins order items, orders, customers, products and the category translation into one table, rebuilt on every run.

- **112,650 rows**, exactly matching `order_items`, with **0 duplicate grain keys** (`order_id`, `order_item_id`).
- Derived fields computed once in the model: `delivery_days` and `delivery_status`.

| delivery_status | Order items | Share |
|---|---:|---:|
| delivered | 110,189 | 97.8% |
| in_progress | 1,912 | 1.7% |
| not_fulfilled | 549 | 0.5% |

**Query performance** (revenue by state and category, 1,394 result groups):

| Query | Runs (s) | Median |
|---|---|---:|
| Raw 5-table join | 1.783, 0.882, 0.812 | 0.882 s |
| `orders_enriched` | 0.677, 0.567, 0.552 | 0.567 s |

**~36% faster**, with simpler SQL for analysts. Both queries return identical results.

### 5. Storage

| Table | CSV | Parquet | Reduction |
|---|---:|---:|---:|
| customers | 9.0 MB | 7.0 MB | 23% |
| orders | 17.7 MB | 9.5 MB | 46% |
| order_items | 15.4 MB | 7.5 MB | 51% |
| products | 2.4 MB | 1.4 MB | 43% |
| **Total** | **44.5 MB** | **25.4 MB** | **~43%** |

`category_translation` (71 rows) is too small to measure meaningfully and is excluded from the total.

### 6. Testing

4 automated tests with pytest, running in about 1 second:

- `orders_enriched` row count equals `order_items` (no rows dropped or duplicated by joins)
- no duplicate grain keys
- `delivery_status` logic is correct
- end-to-end: a bad row is quarantined in `rejects`, with automatic cleanup

---

## How to run

```bash
# 1. Start PostgreSQL
docker run --name olist-db -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=olist -p 5432:5432 -d postgres:16

# 2. Environment
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # set DB_URL

# 3. Data: download the Olist dataset from Kaggle and place the CSVs in data/raw/

# 4. Pipeline
docker exec -i olist-db psql -U postgres -d olist < schema.sql
python3 sources/csv_source.py
python3 -m pipeline.run_quality
python3 -m pipeline.transform
python3 -m pipeline.export_parquet

# 5. Tests
python3 -m pytest -v
```

---

## Key design decisions

- **DuckDB over Spark:** at ~345k rows, a single-machine engine is faster and simpler. Spark becomes the right choice when data outgrows one machine.
- **No foreign keys in the raw layer:** keeps loads independent of table order; referential integrity is enforced by quality rules instead, so violations are reported rather than blocking the load.
- **Quarantine, don't drop:** bad rows stay inspectable and reprocessable.
- **Run IDs:** every quality result and rejected row traces back to a single run.

---

## Roadmap

- [ ] CI with GitHub Actions running the test suite on every push
- [ ] Move all connection settings to `.env`
- [ ] JSON API source (Frankfurter exchange rates) with retries and raw responses saved
- [ ] Incremental loading from PostgreSQL using a timestamp watermark
- [ ] Orchestration (cron or Airflow)
- [ ] Streaming source with Kafka (optional)
