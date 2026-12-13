# preview_data.py

import sqlite3
import pandas as pd

conn = sqlite3.connect("stockpulse.db")

df = pd.read_sql(
    "SELECT * FROM stock_prices LIMIT 5",
    conn
)

print(df.head())
print("\nColumns:")
print(df.columns.tolist())

conn.close()