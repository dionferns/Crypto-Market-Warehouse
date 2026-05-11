# Project 1 — Batch ELT Crypto Market Warehouse

## Objectives

By the end of this project you should be able to confidently discuss and demonstrate: building a batch ELT pipeline end-to-end, dimensional modelling with Kimball methodology, slowly changing dimensions (especially Type 2), incremental loading patterns, data quality testing, orchestration with Airflow, and the medallion (bronze/silver/gold) architecture. You should be able to walk a recruiter through a live dashboard whose data was refreshed by your own pipeline within the last 24 hours.

## Tech stack

Python for ingestion, AWS S3 or Cloudflare R2 for the raw data lake, BigQuery as the warehouse (recommended over Snowflake here because the free tier is permanent rather than 30 days, which keeps your project genuinely live), dbt Core for transformations, Apache Airflow running in Docker for orchestration, Looker Studio for the public dashboard, and GitHub Actions for CI.

## Concepts to learn before you start

Spend two or three days reading before writing code. Cover: what ELT vs ETL means and why ELT won; the medallion architecture (bronze = raw immutable, silver = cleaned and conformed, gold = business-ready aggregates); Kimball's star schema (fact tables, dimension tables, surrogate vs natural keys, grain); the four main SCD types (Type 1 overwrite, Type 2 add new row with validity dates, Type 3 add new column, Type 4 history table); idempotency and why it matters in pipelines; and DAGs as a concept.

## Step-by-step build

### Step 1 — Project scaffolding and local environment

Set up a GitHub repo with a clean structure: ingestion/, dbt/, airflow/, infra/, docs/. Install Python 3.11+, Docker Desktop, the dbt-bigquery adapter, and the Google Cloud CLI. Create a GCP project, enable BigQuery, and create a service account with appropriate IAM roles. Set up pre-commit hooks with ruff and sqlfluff. Concepts to internalise here: infrastructure as code thinking, secrets management (use a .env file locally, never commit credentials), the principle of reproducible environments.

### Step 2 — Build the ingestion layer (bronze)

Write a Python module that pulls from CoinGecko's /coins/markets endpoint (top 250 coins by market cap) and /coins/{id}/market_chart (historical OHLC). Handle rate limiting with exponential backoff using the tenacity library. Write the raw JSON responses to S3/R2 partitioned as raw/source=coingecko/endpoint=markets/date=YYYY-MM-DD/hour=HH/data.json. Concepts here: Hive-style partitioning, why you store raw immutable data (you can always re-derive silver/gold but you can never get the source back), idempotent writes (use deterministic file paths so a re-run overwrites cleanly), API pagination, retry strategies.

### Step 3 — Load bronze into the warehouse

Create external tables in BigQuery that point at your S3/R2 raw files, or use the BigQuery Storage Write API to load JSON directly. Keep the schema as flexible as possible at this stage — load JSON as a STRING or JSON column and let silver handle parsing. Concepts here: schema-on-read vs schema-on-write, external tables vs native tables, the cost model of BigQuery (you pay for bytes scanned, so partitioning by date matters enormously).

### Step 4 — Set up dbt and build the silver layer

Initialise a dbt project. Configure your profiles.yml and dbt_project.yml. Create models/staging/stg_coingecko__markets.sql that parses the raw JSON, casts types, renames columns to a consistent style (snake_case), and produces one row per coin per snapshot. Add dbt tests for not_null, unique on the composite key, and accepted_values where relevant. Concepts here: dbt's ref() and source() functions, materialisations (view, table, incremental, ephemeral), the staging layer pattern from dbt's style guide, testing philosophy.

### Step 5 — Build the gold layer with a proper star schema

This is the heart of the project. Build:

- **dim_coin** — one row per coin (eventually with SCD Type 2 history)
- **dim_date** — generated date dimension with day-of-week, month, quarter, is_weekend
- **fact_daily_prices** — daily grain, one row per coin per day, with measures: open, high, low, close, volume, market_cap

The fact table joins to dimensions on surrogate keys (generate them with dbt_utils.generate_surrogate_key). Concepts here: transaction vs periodic snapshot fact tables (this is a periodic snapshot), grain declaration as the most important modelling decision, conformed dimensions, additive vs semi-additive vs non-additive measures (volume is additive, market cap is semi-additive — you can sum across coins but not across time).

### Step 6 — Implement SCD Type 2 on dim_coin

Coins change categories, get rebranded, change their market cap rank. Use dbt's snapshot feature with strategy='check' on columns like category, name, symbol. This produces a snapshot table with dbt_valid_from and dbt_valid_to columns. Then build dim_coin from that snapshot so each historical version of a coin gets its own surrogate key. Concepts here: the difference between Type 1 (lose history) and Type 2 (preserve history), why fact tables join to the dimension key valid at the time of the fact (not the current one), the surrogate key as the mechanism that makes Type 2 work, dbt snapshots vs hand-rolled SCD logic.

### Step 7 — Add incremental models

Convert fact_daily_prices to an incremental model so each daily run only processes new partitions, not the entire history. Use a unique_key and a where clause filtering on _loaded_at > (select max(_loaded_at) from {{ this }}). Concepts here: incremental strategies (merge, insert_overwrite, append), late-arriving data, the trade-off between full refreshes and incremental loads, partition pruning.

### Step 8 — Add data quality with comprehensive tests

Add tests for: referential integrity between fact and dimensions, row count thresholds (fail if today's run has fewer than 200 coins), freshness tests on sources (fail if raw data is older than 25 hours), and custom singular tests for business rules (price can't be negative, volume can't exceed market cap by more than 10x). Concepts here: data quality dimensions (completeness, accuracy, timeliness, uniqueness, consistency), test severity levels, the difference between schema tests and data tests, alerting on test failures.

### Step 9 — Orchestrate with Airflow

Spin up Airflow locally with docker-compose. Write a DAG with tasks: ingest_coingecko → wait_for_landing → dbt_run_staging → dbt_run_marts → dbt_test → notify_on_failure. Use the BashOperator or the official dbt-airflow provider. Schedule it daily at a sensible time. Concepts here: DAG design principles, task dependencies, Airflow's executor types (local, celery, kubernetes), retries and SLAs, sensors vs operators, the principle of small idempotent tasks over big monolithic ones.

### Step 10 — CI/CD with GitHub Actions

Add a GitHub Actions workflow that runs dbt parse, dbt compile, sqlfluff lint, and dbt build --select state:modified+ on every PR against a CI BigQuery dataset. Concepts here: Slim CI in dbt, the concept of environments (dev/CI/prod), branching strategies for data teams.

### Step 11 — Build and publish the dashboard

Connect Looker Studio to BigQuery. Build a dashboard with: a top-movers panel, a sector heatmap, a historical line chart with a coin selector, and a clearly visible "Data last refreshed at: X" timestamp pulled from a metadata table. Make the dashboard public-viewable. Concepts here: semantic layer thinking, why metrics should live in dbt models not the BI tool, the dashboard as the contract with stakeholders.

### Step 12 — Write the README and architecture diagram

Use Excalidraw or Mermaid to draw the full architecture. Write a README with: project objective, architecture diagram, technologies used, what you learned, how to run it locally, and a screenshot + link to the live dashboard. This README is what recruiters actually read.
