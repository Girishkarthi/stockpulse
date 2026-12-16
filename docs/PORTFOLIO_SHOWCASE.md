# StockPulse — LinkedIn & Resume Showcase Copy

## GitHub & Live Links
- **GitHub Repository:** https://github.com
- **Tableau Public Profile:** https://tableau.com

## LinkedIn Headline
Data Engineer | Snowflake • dbt Core • Apache Airflow • AWS • Python • SQL | Building Automated ETL/ELT Pipelines & Analytics Marts

## Resume Project Bullets
**StockPulse — End-to-End Market Data Engineering & Analytics Pipeline** | *Python, Apache Airflow, Snowflake, dbt Core, Control-M, Power BI, Tableau*
- Architected and deployed an automated daily ETL/ELT pipeline ingesting NSE equity market data via `yfinance` API into **Snowflake**, scheduled post-market close (`16:00 IST`) via **Apache Airflow 3** in Docker/WSL2 with `max_active_runs=1` concurrency safeguards.
- Engineered idempotent Snowflake ingestion using transient staging tables and atomic `MERGE` upserts, eliminating duplicate records across backfills and retries.
- Built modular **dbt Core (`dbt-snowflake`)** staging and analytics mart models (`MART_STOCK_PERFORMANCE`) leveraging `QUALIFY ROW_NUMBER()` deduplication and SQL window functions to compute daily percentage returns and 5-day/20-day moving averages.
- Implemented 6 automated **dbt data quality tests** (uniqueness, non-null constraints, accepted ticker values, and custom OHLC price integrity assertions) alongside **BMC Control-M** Automation API JSON workflow definitions.
- Delivered multi-channel analytics by connecting **Power BI Desktop** (DAX KPIs & interactive slicers) directly to Snowflake marts, publishing a live **Tableau Public** dashboard, and automating `.pptx` executive report generation via `python-pptx`.
