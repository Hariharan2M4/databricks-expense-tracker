# Incremental Lakehouse for Multi-Source Financial Data

**Databricks · Delta Lake · PySpark · Spark SQL · Auto Loader · Lakeflow Declarative Pipelines · Unity Catalog**

An end-to-end data pipeline on Databricks that turns messy, overlapping bank and credit-card statement exports into a clean, de-duplicated, categorized and governed view of where money goes, with monthly budgets, unusual-spend detection, an automated job, a dashboard and a natural-language (Genie) interface.

I built it step by step in the Databricks UI, one concept per module: first by hand (cleaning, `MERGE`, checkpoints, quarantine), then rebuilt as a declarative pipeline, so every design choice is one I can explain.

![Pipeline graph](docs/images/pipeline_graph.png)

---

## The problem

Statement exports from different accounts look simple but break naive analysis:

| Problem | Example | How the pipeline handles it |
|---|---|---|
| Different formats per source | Bank A: `05/04/26`, separate withdrawal/deposit columns. Card: `2026-04-05`, one amount + `DR`/`CR` | Both conformed to one 6-column schema with real `DATE` and `DECIMAL(12,2)` types |
| Overlapping exports | Each monthly file runs 3 days into the next month | Deterministic transaction IDs + idempotent `MERGE` |
| Genuine identical purchases | Two identical coffees on the same day | Occurrence-within-file in the ID keeps both |
| Hidden double counting | Card bill appears as money out of savings *and* money into the card | Categorized as `Transfer`, excluded from income and spending in gold |
| Broken rows | Date `N/A`, empty amount | Safe parsing (`try_` functions) + quarantine table with the reason |
| Unreadable descriptions | `UPI/SWIGGY/swiggy@axisbank/Food order/136171878` | Merchant cleaning + rules + `ai_classify` for the long tail |
| New data keeps arriving | A new statement every month | Auto Loader reads only new files |

## Architecture

```mermaid
flowchart LR
    subgraph RAW["Raw files (UC volume)"]
        A[bank_a/*.csv]
        B[bank_b/*.csv]
    end
    subgraph BRONZE["Bronze (streaming tables)"]
        BA[bronze_bank_a]
        BB[bronze_bank_b]
    end
    subgraph SILVER["Silver"]
        ST[transactions_standardized]
        S[silver_transactions]
        Q[quarantine_transactions]
        C[transactions_categorized]
    end
    subgraph GOLD["Gold"]
        G1[gold_monthly_summary]
        G2[gold_category_spend]
        G3[gold_budget_status]
    end
    REF[(merchant_rules<br/>ai_merchant_categories<br/>budgets)]

    A -->|Auto Loader| BA
    B -->|Auto Loader| BB
    BA --> ST
    BB --> ST
    ST -->|expectations| S
    ST -->|failed rules| Q
    S --> C
    REF --> C
    C --> G1
    C --> G2
    G2 --> G3
    REF --> G3
    GOLD --> D[Dashboard / Genie / Alerts]
```

**Orchestration:** a Databricks Job (`finance-daily`) runs on **file arrival**:

```
refresh_pipeline ──► budget_check ──► any_over_budget? ──(true)──► log_alert
   (ETL pipeline)      (notebook,        (If/else on a           (appends to
                        task value)       task value)             budget_alerts)
```

## Results

| Measure | Result |
|---|---|
| Raw rows ingested (6 months, 2 accounts) | **299**, including overlapping exports and 2 broken rows |
| Unique transactions after de-duplication | **272** (25 overlap duplicates removed) |
| Genuine same-day identical purchases | **Kept**: verified both survive |
| Rows quarantined, with reasons | **2** (`valid_date`, `valid_amount`); the pipeline never crashed |
| Re-running a load / loading a re-exported file | **0** rows inserted (idempotent) |
| Incremental bronze loads (table history) | 102 → 103 → 3 rows: only new files read; runs with no new files wrote nothing |
| Categorized by rules / by AI | **258 (95%)** / **14 (5%)**, 0 left uncategorized |
| AI validated against rule-labelled merchants | **22 / 22** agreed (well-known merchants; see note below) |
| New month end-to-end | One new file flowed file → bronze → silver → gold in a single pipeline run |
| Performance demo (10M rows) | `OPTIMIZE`: ~30 small files → ~1. Liquid clustering on `user_id`: _X of Y files pruned_ |

> **Note on the AI result:** 100% agreement was measured on clean names of well-known brands, which is an easy test. On real statements agreement would likely be lower, so rules stay the first line and every AI decision is labelled `category_source = 'ai'` for review.

## Key engineering decisions

**Duplicate-safe transaction IDs.** A plain "drop identical rows" would delete one of two genuine identical purchases. The ID hashes the transaction details *plus the row's occurrence number within its own file*: a transaction re-exported in another file gets the same ID and collapses, while genuine repeats in one file get different IDs.

```python
key = F.concat_ws("|", "account", F.col("txn_date").cast("string"),
                  F.upper("description"), F.col("amount").cast("string"),
                  "direction", F.coalesce("bank_ref", F.lit("")))
w = Window.partitionBy("source_file", "dedupe_key").orderBy(F.lit(1))
txn_id = F.sha2(F.concat_ws("|", "dedupe_key", F.row_number().over(w)), 256)
```

**Idempotent, incremental loads.** Auto Loader guarantees each *file* is read once; `MERGE` on the deterministic ID guarantees each *transaction* is stored once. Retries and re-sent files change nothing.

**Never fail on bad data.** Serverless runs SQL in ANSI mode, where one bad value stops the whole query. `try_to_timestamp` / `try_cast` turn bad values into NULLs, which expectations route to a quarantine table with the failed rule.

**Keep data complete, apply business rules late.** Transfers stay in silver (the full record of money movement) and are excluded only in gold, where "spending" is defined.

**Rules first, AI for the long tail, and measure the AI.** Rules are free, deterministic and explainable. `ai_classify` is called once per *distinct merchant* (~25 calls instead of 272) and validated against the rules before being trusted.

**Configuration as data.** Merchant rules and budgets are tables; a gold view lists uncategorized merchants so the next rule to add is obvious.

## Features by area

| Area | What's implemented |
|---|---|
| Ingestion | Unity Catalog volume, explicit schemas, Auto Loader with checkpoints, `trigger(availableNow=True)` |
| Delta Lake | Managed tables, `DESCRIBE HISTORY`, time travel, `RESTORE` after an accidental delete |
| Transformation | Standardizing two formats, window functions, `MERGE INTO`, `foreachBatch` + `MERGE` |
| Data quality | Quarantine with `failed_rules`, pipeline expectations (`EXPECT … ON VIOLATION DROP ROW`) |
| AI | `ai_classify` for uncategorized merchants, agreement measured against rules |
| Gold / analytics | Conditional aggregation, `LAG` month-over-month, `RANK` top merchants, mean + 3σ anomaly rule |
| Pipeline | Lakeflow Declarative Pipeline: streaming tables, materialized views, auto-built dependency graph |
| Orchestration | Job with pipeline, notebook and If/else tasks; widgets; task values; file-arrival trigger; repair runs |
| Serving | AI/BI dashboard with linked filters, Genie space with business definitions, SQL alert |
| Governance | `GRANT`/`REVOKE`, column mask, row filter, comments, PII tags, `information_schema`, system tables |
| Performance | Small-files problem, `OPTIMIZE`, liquid clustering and data skipping (10M rows), query profiles, `VACUUM` |

## Screenshots

| Dashboard | Lineage |
|---|---|
| ![Dashboard](docs/images/dashboard.png) | ![Lineage](docs/images/lineage.png) |

| Job run | Data quality (expectations) |
|---|---|
| ![Job run](docs/images/job_run.png) | ![Expectations](docs/images/expectations.png) |

## Repository structure

```
├── notebooks/
│   ├── 01_explore              # profile raw files: schemas, formats, duplicates, broken rows
│   ├── 02_clean_banks          # standardize both banks into one schema
│   ├── 03_delta_basics         # Delta history, time travel, RESTORE
│   ├── 04_silver               # union, quarantine, de-duplication, MERGE
│   ├── 05_categorize           # rules table, non-equi join, ai_classify
│   ├── 06_gold                 # monthly summary, budgets, top merchants, anomalies
│   ├── 07_autoloader           # Auto Loader + incremental silver (bank A)
│   ├── 07b_autoloader_bank_b   # same pattern for bank B
│   ├── 09_budget_check         # job task: widget + task value
│   ├── 09_log_alert            # job task: append overspends to budget_alerts
│   ├── 11_governance           # grants, masks, row filters, tags, system tables
│   └── 12_performance          # OPTIMIZE, liquid clustering, VACUUM
├── pipeline/
│   └── finance_pipeline.sql    # the whole flow as a Lakeflow Declarative Pipeline
└── docs/images/                # screenshots used in this README
```

## How to run it

Built and tested on **Databricks Free Edition** (serverless compute, catalog `workspace`).

1. **Create the schemas and volume** in the SQL Editor:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.finance;
   CREATE SCHEMA IF NOT EXISTS workspace.finance_pipeline;
   CREATE VOLUME IF NOT EXISTS workspace.finance.raw_files;
   ```
2. **Upload the statement CSVs** to `/Volumes/workspace/finance/raw_files/bank_a/` and `.../bank_b/`. The sample data is synthetic: six months of statements with deliberate overlaps and broken rows.
3. **Import this repo** as a Git folder (Workspace → Create → Git folder) and run notebooks `01` to `07b` in order on **Serverless** compute. Notebook `05` creates the `merchant_rules` and `ai_merchant_categories` tables, and `06` creates `budgets`; the pipeline reads all three.
4. **Create the pipeline:** Jobs & Pipelines → Create → ETL pipeline, default catalog `workspace`, schema `finance_pipeline`, source `pipeline/finance_pipeline.sql`. Run it.
5. **Create the job** `finance-daily` with the four tasks shown in the orchestration diagram, and add a file-arrival trigger on `/Volumes/workspace/finance/raw_files/landing/`.

## Roadmap

- [ ] Package the pipeline and job as a **Databricks Asset Bundle** (`databricks bundle generate`), with separate `dev` and `prod` targets
- [ ] **GitHub Actions CI** to validate and deploy the bundle on every push to `main`
- [ ] Scale test: several years of data for many users, with pipeline run times
- [ ] Adapt the parsers to a real bank's export format (kept private, never committed)

## What I learned

- Profile raw data before transforming it; every requirement here came from looking at the files.
- Make every load idempotent: deterministic keys plus `MERGE` make retries harmless.
- Never drop data silently: quarantine it with a reason.
- Verify results against the data itself (before/after counts, table history), not only monitoring metrics.
- Use AI where it adds value, control its cost, and measure it before trusting it.
- File layout is performance: small files and missing clustering explain most slow queries.

---

*All data in this repository is synthetic. No real financial information is included.*
