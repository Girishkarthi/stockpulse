SELECT
    UPPER(TRIM(TICKER)) AS ticker,
    TRADE_DATE AS trade_date,
    OPEN AS open_price,
    HIGH AS high_price,
    LOW AS low_price,
    CLOSE AS close_price,
    VOLUME AS volume,
    LOADED_AT AS loaded_at
FROM {{ source('raw_stockpulse', 'STOCK_DAILY_PRICES') }}
WHERE CLOSE IS NOT NULL
  AND TRADE_DATE IS NOT NULL
