SELECT *
FROM {{ ref('stg_stock_prices') }}
WHERE high_price < low_price
   OR close_price <= 0
   OR volume < 0
