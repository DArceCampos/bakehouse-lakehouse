# Bakehouse Lakehouse

An end-to-end Databricks lakehouse built on Databricks Free Edition while preparing for the **Databricks Certified Data Engineer Associate** exam.

It lands bakery sales files, cleans and models them through bronze, silver and gold layers, secures them with Unity Catalog, orchestrates everything with one Lakeflow Job, and promotes the same code from `bake_dev` to `bake_prod` with a Declarative Automation Bundle (formerly Databricks Asset Bundles).

All data comes from the built-in `samples.bakehouse` schema, so the project needs no outside internet access.

---

## Architecture

```text
samples.bakehouse ──► 01_generate_data ──► /Volumes/<catalog>/raw/landing/
                                             ├── transactions/   (nested JSON, 3 batches)
                                             ├── customers/      (CSV)
                                             ├── customer_cdc/   (JSON change feed)
                                             └── api/            (REST responses)

BRONZE   franchises, suppliers   ← file upload UI
         customers_raw           ← COPY INTO
         transactions            ← Auto Loader (PySpark, availableNow)
         customer_cdc_raw        ← pipeline streaming table (read_files)

SILVER   transactions_clean      ← pipeline streaming table + expectations
         dim_customers           ← pipeline AUTO CDC, SCD type 2
         sales_enriched          ← PySpark module + MERGE WITH SCHEMA EVOLUTION

GOLD     daily_franchise_sales   ← pipeline materialized view, liquid clustered
         current_customers       ← pipeline materialized view
         customer_ltv            ← CTAS table, liquid clustered, row filter
         v_top_products          ← view
         st_large_lines          ← streaming table (optional)

OPS      table_inventory, dq_results, quarantine, country_kpis
```

---

## Repository layout

```text
bakehouse-lakehouse/
├── databricks.yml                  # bundle: variables and dev / prod targets
├── resources/
│   ├── bakehouse_pipeline.yml      # Lakeflow Spark Declarative Pipeline
│   └── bakehouse_job.yml           # Lakeflow Job (bakehouse_daily)
├── src/
│   ├── 00_setup.sql                # catalog, schemas, volumes
│   ├── 01_generate_data.py         # writes batch 1, 2 or 3 of source files
│   ├── 02_ingest_copy_into.py      # customers  -> bronze.customers_raw
│   ├── 03_ingest_autoloader.py     # transactions -> bronze.transactions
│   ├── 04_ingest_rest.py           # UC REST API -> ops.table_inventory
│   ├── 05_silver_enrichment.py     # silver.sales_enriched (MERGE)
│   ├── 06_quality_gate.py          # integration check + task values
│   ├── 07_quarantine_report.py     # ops.quarantine
│   ├── 08_country_kpi.py           # For each iteration -> ops.country_kpis
│   ├── 09_on_failure.py            # Run if: at least one failed
│   ├── freshness_check.sql         # SQL task
│   ├── bakehouse/
│   │   ├── __init__.py
│   │   └── transformations.py      # pure, testable functions
│   └── pipeline/
│       ├── bronze_cdc.sql
│       ├── silver.sql
│       └── gold.sql
└── tests/
    ├── conftest.py                 # spark fixture
    ├── test_transformations.py     # pytest unit tests
    └── run_tests.py                # notebook that runs pytest (first job task)
```

Data never lives in this repo. Source files live in Unity Catalog volumes.

---

## Unity Catalog objects

| Catalog | Schemas | Volumes |
| --- | --- | --- |
| `bake_dev` | `raw`, `bronze`, `silver`, `gold`, `ops` | `raw.landing`, `raw.checkpoints` |
| `bake_prod` | same as dev | same as dev |

If `CREATE CATALOG` is not allowed in your workspace, use the `workspace` catalog with schemas prefixed `dev_` and `prod_`, and change the bundle variables to match.

---

## Compute

| Workload | Compute used here | On a full workspace |
| --- | --- | --- |
| Notebook development | Serverless notebook | All-purpose cluster (interactive, highest cost per DBU) or serverless |
| Scheduled job tasks | Serverless jobs | Job cluster (cheaper, slower start) or serverless (fast start, no cluster management) |
| Pipeline | Serverless pipeline | Serverless is the recommended default |
| Dashboard, SQL task, analyst queries | Serverless Starter Warehouse (2X-Small) | Serverless SQL warehouse with autoscaling for many concurrent users |

---

## Ingestion decision table

| Situation | Method | Used in |
| --- | --- | --- |
| Small local file, one time | File upload UI | `bronze.franchises`, `bronze.suppliers` |
| One-off load from files or a table | CTAS + `read_files` | `bronze.customers_ctas` (exercise) |
| Thousands of files, idempotent SQL batch | `COPY INTO` | `02_ingest_copy_into.py` |
| Many files, schema drift, near real time | Auto Loader / streaming table + `read_files` | `03_ingest_autoloader.py`, `pipeline/bronze_cdc.sql` |
| SaaS app or database with CDC | Lakeflow Connect managed connector | Not run (Free Edition) |
| Custom API or JDBC source on a schedule | Notebook + REST/JDBC + Lakeflow Jobs | `04_ingest_rest.py` |
| Tool already licensed (Fivetran, dbt) | Partner Connect | Not run |

---

## Getting started

### Prerequisites

- A Databricks Free Edition workspace
- A GitHub account linked in **Settings → Linked accounts → Git integration**
- The Databricks CLI on your laptop (for bundle deployment)

### 1. Clone into a Git folder

**Workspace → Create → Git folder**, paste this repo's URL, and create a feature branch.

### 2. Create the Unity Catalog objects

Run `src/00_setup.sql` twice: once with `catalog = bake_dev`, once with `catalog = bake_prod`.

### 3. Generate the first batch of files

Run `src/01_generate_data.py` with `batch = 1`.

Run batches 2 and 3 later, one at a time, and **never rerun a batch**, because rewritten files get new names and are ingested again.

| Batch | What it adds |
| --- | --- |
| 1 | First third of transactions, odd customer IDs, full customer INSERT feed |
| 2 | Second third of transactions, even customer IDs, customer UPDATEs and DELETEs |
| 3 | Last third of transactions with a new `promo_code` column, customers with a new `loyalty_tier` column, more UPDATEs and DELETEs |

Each batch also injects 20 broken transactions (null `customer_id`, quantity `-1`) and about 3% duplicate rows.

### 4. Upload the reference tables

Download `samples.bakehouse.sales_franchises` and `sales_suppliers` as CSV from the SQL editor, then use **New → Add or upload data → Create or modify table** to create `bronze.franchises` and `bronze.suppliers`.

For prod, copy them:

```sql
CREATE TABLE bake_prod.bronze.franchises AS SELECT * FROM bake_dev.bronze.franchises;
CREATE TABLE bake_prod.bronze.suppliers  AS SELECT * FROM bake_dev.bronze.suppliers;
```

---

## Deploying with the bundle

```bash
databricks auth login --host https://<your-workspace-host>

databricks bundle validate
export BUNDLE_VAR_alert_email="you@example.com"   # never stored in YAML

databricks bundle deploy -t dev
databricks bundle run    -t dev bakehouse_daily

databricks bundle deploy -t prod
databricks bundle run    -t prod bakehouse_daily
```

| Variable | dev | prod | Purpose |
| --- | --- | --- | --- |
| `catalog` | `bake_dev` | `bake_prod` | Target catalog |
| `max_bad_rows` | `50` | `10` | Bad rows allowed before the job quarantines |
| `alert_email` | from `BUNDLE_VAR_alert_email` | same | Failure notifications |
| `warehouse_id` | lookup `Serverless Starter Warehouse` | same | SQL and dashboard tasks |

In `dev` (`mode: development`), resource names get a `[dev <you>]` prefix and triggers are paused.

Free Edition allows one active pipeline per type, so never run the dev and prod pipelines at the same time.

---

## The job: `bakehouse_daily`

| Task | Type | Depends on | Notes |
| --- | --- | --- | --- |
| `unit_tests` | Notebook | none | Runs pytest |
| `ingest_transactions` | Notebook | `unit_tests` | 2 retries, 1 min apart (absorbs Auto Loader schema evolution) |
| `ingest_customers` | Notebook | `unit_tests` | COPY INTO |
| `ingest_api` | Notebook | `unit_tests` | REST client |
| `run_pipeline` | Pipeline | the three ingest tasks | 60 min timeout, 20 min duration warning |
| `enrich_sales` | Notebook | `run_pipeline` | MERGE into silver |
| `freshness_check` | SQL file | `run_pipeline` | Minutes since last load |
| `quality_gate` | Notebook | `enrich_sales` | Sets task values `bad_rows`, `countries` |
| `too_many_bad_rows` | If/else | `quality_gate` | `bad_rows > max_bad_rows` |
| `quarantine_report` | Notebook | condition = true | |
| `country_kpis` | For each | condition = false | One iteration per country, concurrency 2 |
| `refresh_dashboard` | Dashboard | `country_kpis` | `Bakehouse sales` dashboard |
| `on_failure_log` | Notebook | `quality_gate` | Run if: at least one failed |

Trigger: **file arrival** on `/Volumes/<catalog>/raw/landing/transactions/`.

---

## Data quality

| Rule | Where | On violation |
| --- | --- | --- |
| `customer_id IS NOT NULL` | `silver.transactions_clean` | Drop row |
| `quantity > 0` | `silver.transactions_clean` | Drop row |
| `event_ts IS NOT NULL` | `silver.transactions_clean` | Fail update |
| Known payment method | `silver.transactions_clean` | Warn |
| `revenue >= 0` | `gold.daily_franchise_sales` | Fail update |
| No transactions lost between bronze and silver | `06_quality_gate.py` | Fail task |

---

## Governance

| Control | Object | Rule |
| --- | --- | --- |
| Grants | `gold` schema | `bakehouse_analysts` can `USE SCHEMA` and `SELECT` |
| Column mask | `silver.sales_enriched.card_number` | Full value only for `bakehouse_finance` (`ops.mask_card`) |
| Row filter | `gold.customer_ltv` | Admins see all countries, others see one (`ops.country_filter`) |
| ABAC policy (optional) | `silver` schema | Masks any column tagged `pii = card` |

---

## Tests

Unit tests use small in-memory DataFrames and `pyspark.testing.assertDataFrameEqual`. They need no tables or storage.

Run them from the `tests/run_tests.py` notebook. In the job, a failing test stops every downstream task.

The integration check (`06_quality_gate.py`) runs on real tables after the pipeline and compares bronze and silver.

---

## Free Edition limitations

These exam topics are studied but not executed in this project:

- External tables, external locations, `SET MANAGED` / `UNSET MANAGED`
- Lakeflow Connect database connectors with CDC, and JDBC to an outside database
- Auto Loader file notification mode
- `spark.sql.autoBroadcastJoinThreshold`, executor and driver memory, `spark.default.parallelism` (not settable on serverless)
- The classic Spark UI and cluster startup failures (serverless shows a query profile instead)
