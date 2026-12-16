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
    tags=["stockpulse", "yfinance", "snowflake", "dbt"],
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

        # Write a temporary profiles.yml inside /tmp so secrets stay out of Git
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
      schema: "{conn.schema or 'PUBLIC'}"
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

    create_tables >> extract_and_stage_prices() >> merge_to_target >> run_dbt_models_and_tests()

stockpulse_etl_pipeline()
