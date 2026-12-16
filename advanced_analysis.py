import sqlite3
import pandas as pd

conn = sqlite3.connect("stockpulse.db")

# Highest closing price by stock
query = """
SELECT
    Ticker,
    MAX(Close) AS Highest_Close,
    MIN(Close) AS Lowest_Close,
    ROUND(AVG(Close), 2) AS Avg_Close
FROM stock_prices
GROUP BY Ticker
ORDER BY Highest_Close DESC
"""

df = pd.read_sql(query, conn)

print(df)

conn.close()