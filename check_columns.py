import sqlite3
import pandas as pd

conn = sqlite3.connect("stockpulse.db")

df = pd.read_sql(
    "PRAGMA table_info(stock_prices)",
    conn
)

print(df)

conn.close()