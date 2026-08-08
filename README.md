# Retail Sales Lakehouse — Batch Medallion Pipeline

A governed, queryable **sales lakehouse** built locally with **PySpark + Delta Lake**
(medallion bronze → silver → gold) and served through a **FastAPI** service backed by
**DuckDB**. Designed so both BI dashboards and a future GenAI "ask your data" chatbot can
consume the same trusted gold table.

---

## Architecture

![Architecture diagram](docs/architecture.png)

<details>
<summary>Text / Mermaid version</summary>

```mermaid
flowchart LR
    subgraph Raw["documents/*.csv"]
      O[raw_orders] & OI[raw_order_items] & P1[raw_products] & P2[raw_products_v2] & C[raw_customers] & FX[exchange_rates]
    end
    Raw --> B[("Bronze Delta<br/>dim_* raw, as-is + drift")]
    B --> S[("Silver Delta<br/>dim_* cleaned & conformed")]
    S --> G[("Gold Delta<br/>fact_daily_revenue")]
    G --> D["DuckDB delta_scan"]
    D --> API["FastAPI<br/>/revenue · /ask"]
    API --> BI["BI / GenAI chatbot"]
```

</details>

| Layer | Purpose | Engine | Format |
|-------|---------|--------|--------|
| **Bronze** | Faithful raw landing (schema-on-read, all strings) + product **schema-drift** capture; one `dim_*` table per source | PySpark | Delta |
| **Silver** | Cleaned & conformed: dedupe orders, standardize dates/currency, resolve product drift; `dim_*` tables | PySpark `spark.sql` | Delta |
| **Gold** | Single **fact table** `fact_daily_revenue` — daily revenue by category, region, currency (+ USD-normalized). Conformed dimensions live in bronze/silver as `dim_*` | PySpark `spark.sql` | Delta (partitioned by `order_date`) |
| **Serving** | Low-latency reads for the API / GenAI chatbot | **DuckDB** (`delta_scan`) | — |

---

## Repository layout

```
Retail Lakehouse/
├─ documents/                     # raw input CSVs (provided)
├─ notebooks/                     # ⭐ pipeline as notebooks
│  ├─ Configuration_init.ipynb    #   shared: env, paths, helpers, get_spark()
│  ├─ Bronze.ipynb                #   raw landing + schema-drift capture (dim_*)
│  ├─ Silver.ipynb                #   cleaning & conforming (spark.sql, dim_*)
│  ├─ Gold.ipynb                  #   fact_daily_revenue + verify + idempotency + serving
│  ├─ Validation.ipynb            #   data-quality gates (schema, nulls, dup/RI, counts)
│  └─ Post_Processing.ipynb       #   business insights / analysis on the gold mart
├─ src/
│  └─ api/                        # FastAPI service (reads gold via DuckDB)
│     ├─ main.py  models.py  db.py
├─ tests/test_api.py             # automated API tests (DuckDB fixture, no Spark)
├─ lakehouse/                     # generated Delta tables (git-ignored)
├─ requirements.txt
└─ README.md
```

The notebooks are the primary, documented deliverable.

---

## Data-quality issues handled (explicitly)

| Issue in raw data | Where | How it's handled |
|---|---|---|
| Duplicate orders (15 dup `order_id`s) | silver | `ROW_NUMBER()` dedupe → 200 unique orders |
| Null customer IDs | silver | kept (revenue still counts), flagged `is_customer_missing`, defaulted `UNKNOWN` |
| 4 inconsistent date formats | silver | `TRY_TO_DATE` coalesce: `yyyy-MM-dd`, `yyyy-MM-dd HH:mm:ss`, `MM/dd/yyyy`, `MMM dd, yyyy` |
| Malformed numerics (`abc` unit_price) | silver | `TRY_CAST` → NULL, row filtered out |
| Multiple currencies | gold | joined to `exchange_rates`, `revenue_usd = Σ(line_amount × rate_to_usd)` |
| **Product schema drift** (new `brand`, renamed categories, new rows) | bronze→silver | bronze unions v1+v2 with `allowMissingColumns` (superset schema); silver keeps latest version per product and canonicalizes categories — **downstream never breaks** |

**Idempotent single-day reprocessing:** gold is partitioned by `order_date`; a single bad day is
recomputed with Delta `replaceWhere = "order_date = '<day>'"`. Re-running the same day twice leaves
row counts unchanged (verified in `Gold.ipynb`).

**Gold fact table:**
- `fact_daily_revenue` (grain: `order_date, region, category, currency`) with measures
  `revenue_native, revenue_usd, order_count, updated_at`.
- Conformed dimensions live in bronze/silver as `dim_orders`, `dim_order_items`, `dim_products`,
  `dim_customers`, `dim_exchange_rates`. BI tools join the fact back to `dim_products` /
  `dim_customers` on `product_id` / `customer_id` when attribute detail is needed.

---

## Setup (Windows, one-time)

Prereqs installed during setup: **JDK 17**, Hadoop **winutils**, and the Python packages.

```powershell
# 1. Java (JVM for Spark)
winget install --id Microsoft.OpenJDK.17 -e
setx JAVA_HOME "C:\Program Files\Microsoft\jdk-17.0.20.8-hotspot"

# 2. Hadoop winutils shim (Spark needs it on Windows)
$hadoop = "$env:USERPROFILE\hadoop\bin"; New-Item -ItemType Directory -Force $hadoop | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin"
Invoke-WebRequest "$base/winutils.exe" -OutFile "$hadoop\winutils.exe"
Invoke-WebRequest "$base/hadoop.dll"   -OutFile "$hadoop\hadoop.dll"
setx HADOOP_HOME "$env:USERPROFILE\hadoop"

# 3. Python deps
python -m pip install -r requirements.txt

# 4. Put the Delta jars on PySpark's classpath (avoids a slow Ivy resolution in Jupyter)
$ivy = "$env:USERPROFILE\.ivy2.5.2\jars"
$dst = python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))"
# The io.delta_*.jar / io.unitycatalog_*.jar are fetched once by delta-spark; copy them in:
Get-ChildItem $ivy -Filter "io.delta_*.jar"        | Copy-Item -Destination $dst -Force
Get-ChildItem $ivy -Filter "io.unitycatalog_*.jar" | Copy-Item -Destination $dst -Force
```

> The notebooks/scripts set `JAVA_HOME`, `HADOOP_HOME` and `SPARK_LOCAL_IP=127.0.0.1`
> automatically at runtime, so a fresh terminal isn't required.

---

## Run the pipeline

### Option A — Notebooks (recommended)

Open each notebook, select the Python kernel, and **Run All**, in order:

1. `notebooks/Bronze.ipynb`
2. `notebooks/Silver.ipynb`
3. `notebooks/Gold.ipynb`
4. `notebooks/Validation.ipynb` — data-quality gate (run after Gold)
5. `notebooks/Post_Processing.ipynb` — business insights (reads the gold fact table)

Each starts with `%run Configuration_init.ipynb` then `spark = get_spark()`.
`Gold.ipynb` builds the fact table, verifies totals, proves idempotent reprocessing,
and previews the result with DuckDB.

**Reprocess a single bad day** (idempotent): in `Gold.ipynb`, call `build_gold('2026-01-05')`.

---

## FastAPI service

```powershell
uvicorn src.api.main:app --reload
```

| Endpoint | Example | Description |
|---|---|---|
| `GET /health` | `/health` | Liveness + whether gold is queryable |
| `GET /revenue` | `/revenue?region=Europe&category=Electronics&date_from=2026-01-05&date_to=2026-01-07` | Filtered daily revenue (JSON) with totals |
| `GET /ask` | `/ask?q=what was our best region?` | **GenAI stretch** — NL → gold query (heuristic demo + LLM prompt template) |

Input validation (Pydantic + FastAPI `Query`), error handling (400 for bad dates / inverted
ranges, 503 if gold missing, 500 for engine errors), and JSON responses are included.

### Tests

```powershell
python -m pytest -q      # 8 passing; uses a DuckDB Parquet fixture, no Spark/Java needed
```

---

## Production orchestration & monitoring

How this batch pipeline would run and be watched in production (Fabric Data Factory assumed;
Databricks Workflows / Airflow are equivalent).

### Job scheduling

- **One orchestrated pipeline**, tasks chained by dependency:
  `Bronze → Silver → Gold → Validation → (refresh consumers)`. Each task only starts if the
  previous one succeeded.
- **Cadence:** hourly trigger (`cron 0 * * * *`). The gold write is incremental and
  partition-scoped, so it comfortably meets a **≤ 1-hour freshness SLA**. A **nightly full
  rebuild** runs as a safety net / drift correction.
- **Parameterized by `process_date`:** the normal run processes the current window; **backfills**
  pass an explicit date (or date range) and call `build_gold('YYYY-MM-DD')`. Because gold writes
  with Delta `replaceWhere` per `order_date`, retries and backfills are **idempotent** — no doubled
  rows, other days untouched.
- **Retries:** each task retries with exponential backoff; the idempotent writes make retries safe.
- **Environments & secrets:** dev/test/prod are separated by config (paths, storage credentials via
  managed identity / Key Vault), never hard-coded.

### Alerting on failed / late runs

- **Failed runs:** any task failure raises a pipeline alert → Teams/email/**PagerDuty** for on-call.
- **Late runs (SLA miss):** a freshness check asserts the current-hour partition exists by `hh:15`
  (e.g. `MAX(order_date)` / `updated_at` within the window). If not, page — a run that never
  started is as bad as one that failed.
- **Data-quality gates:** `Validation.ipynb` asserts schema, non-null keys, no duplicate keys,
  referential integrity, non-negative revenue, and row-count deltas vs a saved baseline. A gate
  failure **fails the pipeline and alerts** rather than publishing bad data.
- **Anomaly warnings (non-paging):** spikes in unparsed dates / null customers, or a day-over-day
  revenue swing beyond a threshold, post a warning to review.
- **Observability:** each run emits metrics (rows written, duration, DQ counts) to a metrics/log
  store, with a dashboard for trend plus a freshness/heartbeat panel.

### Who owns schema changes

- **Data Engineering owns the silver contract** — the stable, documented interface every downstream
  consumer (gold, API, BI, GenAI) depends on.
- **Bronze absorbs drift:** product v1/v2 are unioned with `allowMissingColumns` (superset schema),
  so producers can **add** columns or rows without breaking ingestion.
- **Silver canonicalizes:** keeps the latest product version, standardizes categories, and enforces
  types — so the contract stays stable even as raw inputs change.
- **Change process:** source/producer teams propose raw changes via PR; DE reviews impact on the
  silver contract. **Additive** changes flow through automatically; **breaking** changes (renames,
  type changes, drops) require a versioned migration and consumer sign-off before merge. CI runs the
  API tests and a schema-diff check on the gold contract to catch regressions early.
- **Reprocess a bad day:** call `build_gold('YYYY-MM-DD')` in `Gold.ipynb` — idempotent via
  `replaceWhere`.

## GenAI "ask your data" (stretch)

`GET /ask` ships a lightweight rule-based NL→SQL interpreter plus a documented LLM prompt
template (see `src/api/main.py`). In production, swap the interpreter for an LLM call that emits
DuckDB SQL against the single `gold` table, then execute it read-only — the narrow, well-typed
gold schema keeps prompts small and results reliable.

---

## Scope & decisions

Time-boxed build. A few deliberate calls on **where to stop**:

**In scope (the brief):** medallion bronze → silver → gold in PySpark + Delta; the daily-revenue
gold table (category / region / currency-normalized); explicit handling of every seeded
data-quality issue; a FastAPI service with validation, error handling, and automated tests; and the
production orchestration/monitoring write-up above.

**Deliberately kept simple:**
- **Local Delta, not a warehouse.** DuckDB `delta_scan` serves reads directly off the gold table —
  no Snowflake/BigQuery to keep the project self-contained and runnable offline.
- **Notebooks as the pipeline.** Chosen for readability/narration over a packaged Spark job; the
  logic is identical.
- **Heuristic `/ask`.** A rule-based NL→SQL stand-in with a real LLM prompt template — demonstrates
  the pattern without a paid API dependency.
- **No auth / rate-limiting on the API.** Out of scope for a local demo.

**What I'd add with more time (in priority order):**
1. **CI** (GitHub Actions): run `pytest` + a schema-diff check on the gold contract on every PR.
2. **Real orchestrator config** — a Fabric Data Factory / Airflow DAG wiring the layers with the
   retry, SLA, and alerting rules described above (here they're documented, not codified).
3. **Declarative DQ tests** (dbt tests / Great Expectations) instead of hand-written asserts in
   `Validation.ipynb`.
4. **API hardening** — auth (API key / OAuth), rate limiting, pagination on `/revenue`.
5. **True incremental ingestion** (watermark / CDC) rather than full-file reloads at bronze.
6. **Metrics export** (rows written, durations, DQ counts) to a dashboard for the freshness/heartbeat
   panels the monitoring section calls for.
