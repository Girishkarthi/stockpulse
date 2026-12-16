from datetime import datetime, timedelta
import os
import subprocess
import pendulum
import yfinance as yf
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

local_tz = pendulum.timezone("Asia/Kolkata")

TICKERS = ["RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS"]
TARGET_TABLE = "STOCK_DAILY_PRICES"
STAGE_TABLE = "STG_STOCK_DAILY_PRICES"
DBT_PROJECT_DIR = "/opt/airflow/stockpulse_dbt"

default_args = {
    "owner": "girish",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id="stockpulse_etl",
    default_args=default_args,
    start_date=datetime(2026, 12, 1, tzinfo=local_tz),
    schedule="0 16 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["stockpulse", "yfinance", "snowflake", "dbt", "cortex-ai"],
)
def stockpulse_etl_pipeline():

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables_if_not_exists",
        conn_id="snowflake_default",
        sql=f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            TICKER VARCHAR(20),
            TRADE_DATE DATE,
            OPEN FLOAT,
            HIGH FLOAT,
            LOW FLOAT,
            CLOSE FLOAT,
            VOLUME BIGINT,
            LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            PRIMARY KEY (TICKER, TRADE_DATE)
        );

        CREATE OR REPLACE TRANSIENT TABLE {STAGE_TABLE} LIKE {TARGET_TABLE};
        """,
    )

    @task
    def extract_and_stage_prices():
        rows = []
        for symbol in TICKERS:
            df = yf.Ticker(symbol).history(period="5d")
            if df.empty:
                continue
            df = df.reset_index()
            for _, r in df.iterrows():
                trade_date = r["Date"].strftime("%Y-%m-%d")
                rows.append((
                    symbol,
                    trade_date,
                    round(float(r["Open"]), 4),
                    round(float(r["High"]), 4),
                    round(float(r["Low"]), 4),
                    round(float(r["Close"]), 4),
                    int(r["Volume"]),
                ))

        if not rows:
            raise ValueError("No stock data fetched from yfinance.")

        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        conn = hook.get_conn()
        cursor = conn.cursor()
        try:
            insert_sql = f"""
            INSERT INTO {STAGE_TABLE} (TICKER, TRADE_DATE, OPEN, HIGH, LOW, CLOSE, VOLUME)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """
            cursor.executemany(insert_sql, rows)
            conn.commit()
        finally:
            cursor.close()
            conn.close()

        return len(rows)

    merge_to_target = SQLExecuteQueryOperator(
        task_id="merge_to_target_table",
        conn_id="snowflake_default",
        sql=f"""
        MERGE INTO {TARGET_TABLE} AS tgt
        USING {STAGE_TABLE} AS src
        ON tgt.TICKER = src.TICKER AND tgt.TRADE_DATE = src.TRADE_DATE
        WHEN MATCHED THEN UPDATE SET
            tgt.OPEN = src.OPEN,
            tgt.HIGH = src.HIGH,
            tgt.LOW = src.LOW,
            tgt.CLOSE = src.CLOSE,
            tgt.VOLUME = src.VOLUME,
            tgt.LOADED_AT = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT (TICKER, TRADE_DATE, OPEN, HIGH, LOW, CLOSE, VOLUME)
        VALUES (src.TICKER, src.TRADE_DATE, src.OPEN, src.HIGH, src.LOW, src.CLOSE, src.VOLUME);
        """,
    )

    @task
    def run_dbt_models_and_tests():
        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        conn = hook.get_connection("snowflake_default")
        extra = conn.extra_dejson

        profile_yml = f"""
stockpulse:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: "{extra.get('account', '')}"
      user: "{conn.login}"
      password: "{conn.password}"
      role: "{extra.get('role', '')}"
      database: "{extra.get('database', '')}"
      warehouse: "{extra.get('warehouse', '')}"
      schema: "{conn.schema or 'STOCK_ANALYTICS'}"
      threads: 4
"""
        with open("/tmp/profiles.yml", "w") as f:
            f.write(profile_yml)

        env = os.environ.copy()
        env["DBT_PROFILES_DIR"] = "/tmp"

        for cmd in [["dbt", "run"], ["dbt", "test"]]:
            result = subprocess.run(
                cmd,
                cwd=DBT_PROJECT_DIR,
                env=env,
                capture_output=True,
                text=True,
            )
            print(result.stdout)
            if result.returncode != 0:
                print(result.stderr)
                raise RuntimeError(f"{' '.join(cmd)} failed:\n{result.stderr}")

    @task
    def ingest_and_merge_news():
        news_rows = []
        for symbol in TICKERS:
            articles = yf.Ticker(symbol).news or []
            for item in articles[:5]:
                content = item.get("content", item)
                news_id = str(content.get("id") or item.get("uuid") or f"{symbol}_{content.get('title', '')[:40]}")
                title = str(content.get("title") or "")
                summary = str(content.get("summary") or content.get("description") or title)
                publisher = str((content.get("provider") or {}).get("displayName") or item.get("publisher") or "Yahoo Finance")
                pub_date = str(content.get("pubDate") or datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"))[:19].replace("T", " ")
                if title:
                    news_rows.append((news_id, symbol, pub_date, publisher, title[:1000], f"{title}. {summary}"[:5000]))

        if not news_rows:
            return 0

        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("CREATE TABLE IF NOT EXISTS STOCK_NEWS (NEWS_ID VARCHAR(100) PRIMARY KEY, TICKER VARCHAR(20), PUBLISHED_AT TIMESTAMP_NTZ, PUBLISHER VARCHAR(200), HEADLINE VARCHAR(1000), ARTICLE_TEXT VARCHAR(5000), LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());")
            cur.execute("CREATE OR REPLACE TRANSIENT TABLE STG_STOCK_NEWS LIKE STOCK_NEWS;")
            cur.executemany(
                "INSERT INTO STG_STOCK_NEWS (NEWS_ID, TICKER, PUBLISHED_AT, PUBLISHER, HEADLINE, ARTICLE_TEXT) VALUES (%s, %s, TRY_TO_TIMESTAMP_NTZ(%s), %s, %s, %s)",
                news_rows,
            )
            cur.execute("""
                MERGE INTO STOCK_NEWS AS tgt
                USING STG_STOCK_NEWS AS src
                ON tgt.NEWS_ID = src.NEWS_ID
                WHEN NOT MATCHED THEN INSERT (NEWS_ID, TICKER, PUBLISHED_AT, PUBLISHER, HEADLINE, ARTICLE_TEXT)
                VALUES (src.NEWS_ID, src.TICKER, src.PUBLISHED_AT, src.PUBLISHER, src.HEADLINE, src.ARTICLE_TEXT);
            """)
            conn.commit()
        finally:
            cur.close()
            conn.close()
        return len(news_rows)

    verify_cortex_news_udf = SQLExecuteQueryOperator(
        task_id="verify_cortex_news_udf",
        conn_id="snowflake_default",
        sql="SELECT STOCKPULSE_DB.STOCK_ANALYTICS.GET_RECENT_STOCK_NEWS('INFY.NS');",
    )

    (
        create_tables
        >> extract_and_stage_prices()
        >> merge_to_target
        >> run_dbt_models_and_tests()
        >> ingest_and_merge_news()
        >> verify_cortex_news_udf
    )

stockpulse_etl_pipeline()
