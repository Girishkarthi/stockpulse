WITH staged AS (
    SELECT * FROM {{ ref('stg_stock_prices') }}
),
calculated AS (
    SELECT
        ticker,
        trade_date,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date) AS prev_close,
        ROUND(
            ((close_price - LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date))
            / NULLIF(LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date), 0)) * 100,
            2
        ) AS daily_return_pct,
        ROUND(
            AVG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW),
            2
        ) AS sma_5d,
        ROUND(
            AVG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW),
            2
        ) AS sma_20d,
        loaded_at
    FROM staged
)
SELECT * FROM calculated
