import sqlite3
import pandas as pd

conn = sqlite3.connect("stockpulse.db")

# Average closing price per stock
query = """
SELECT
    Ticker,
    ROUND(AVG(Close), 2) AS Avg_Close
FROM stock_prices
GROUP BY Ticker
ORDER BY Avg_Close DESC
"""

df = pd.read_sql(query, conn)

print("\nAverage Closing Price")
print(df)

conn.close()