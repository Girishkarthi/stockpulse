# StockPulse — End-to-End Market Data Engineering Pipeline

An automated, zero-cost market data pipeline ingesting daily NSE stock prices (`yfinance`), loading into **Snowflake**, transforming & validating with **dbt Core**, orchestrating via **Apache Airflow** (with **BMC Control-M** workflow definitions), and generating executive **PowerPoint (`.pptx`)** decks.

## Architecture
`yfinance API` ➔ `Apache Airflow (Docker/WSL)` ➔ `Snowflake (RAW Staging & Merge)` ➔ `dbt Core (Staging, Marts & Data Quality Tests)` ➔ `PowerPoint (.pptx) / BI Reporting`

## Key Highlights
- **Idempotent Snowflake Ingestion:** Stage + `MERGE` upsert strategy prevents duplicate records across reruns.
- **dbt Core Transformations & QA:** Builds `STG_STOCK_PRICES` (with `QUALIFY ROW_NUMBER()` deduplication) and `MART_STOCK_PERFORMANCE` (daily % returns, 5-day & 20-day moving averages) guarded by 6 automated schema and custom OHLC tests.
- **Enterprise Orchestration:** Scheduled Mon–Fri at 16:00 IST post-market close (`max_active_runs=1`), paired with a Control-M Automation API JSON workflow (`control_m/stockpulse_workflow.json`).
- **Automated Reporting:** Queries validated Snowflake marts to generate formatted PowerPoint slide decks (`reporting/generate_deck.py`).
