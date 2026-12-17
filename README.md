# StockPulse — End-to-End Data Engineering, Snowflake Cortex AI & GenAI Analytics

An automated market data engineering and GenAI analytics platform that ingests daily NSE equity prices and live market news (`yfinance`), loads them idempotently into **Snowflake**, transforms and validates metrics via **dbt Core**, orchestrates a 6-task workflow via **Apache Airflow 3** (with **BMC Control-M** enterprise job definitions), and delivers insights across **Snowflake Cortex Analyst & Streamlit**, **Power BI**, **Tableau Public**, and automated **PowerPoint (`.pptx`)** decks.

---

## Architecture

```text
[yfinance API (OHLCV Prices + Market News)]
        │
        ▼  (Automated Mon–Fri @ 16:00 IST via Apache Airflow 3)
[Snowflake Staging & Atomic MERGE Upserts (STOCKPULSE_DB)]
        │
        ▼  (dbt run & dbt test — 6 Automated Data Quality Gates)
[Analytics Marts (STOCK_ANALYTICS.MART_STOCK_PERFORMANCE & STOCK_NEWS)]
        │
        ├──► [Snowflake Cortex Analyst (Semantic View) + Streamlit AI Chat]
        ├──► [Power BI Desktop (.pbix) & Tableau Public Web Dashboard]
        └──► [Automated Executive PowerPoint Deck (python-pptx)]
```

---

## Key Engineering & GenAI Highlights
- **6-Task Automated Airflow 3 Pipeline:** Scheduled post-market close (`16:00 IST`, `max_active_runs=1`) to extract prices, merge into Snowflake, run dbt models/tests, ingest live market news, and verify GenAI retrieval UDFs.
- **Snowflake & dbt Core Modeling:** Uses transient staging tables, atomic `MERGE` upserts, `QUALIFY ROW_NUMBER()` deduplication, and SQL window functions (`LAG`, 5D/20D rolling averages) validated by 6 automated schema and custom OHLC tests.
- **Snowflake Cortex AI & GenAI Exploration:** Configured a governed **Semantic View (`STOCK_PERFORMANCE_SV`)** for natural-language Text-to-SQL via **Cortex Analyst**, evaluated `AI_COMPLETE` / Cortex Agents, and deployed a **Streamlit in Snowflake** conversational analytics app (`stockpulse_cortex/streamlit_app.py`) combining dbt marts with live news UDFs.
- **Enterprise Orchestration & Multi-Channel BI:** Includes BMC Control-M Automation API JSON workflows (`control_m/stockpulse_workflow.json`), Power BI Desktop dashboards, Tableau Public visualizations, and automated `.pptx` executive reporting.
