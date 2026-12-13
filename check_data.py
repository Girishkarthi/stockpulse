import sqlite3
import pandas as pd

conn = sqlite3.connect("stockpulse.db")

df = pd.read_sql(
    "SELECT * FROM stock_prices LIMIT 10",
    conn
)

print(df)

conn.close()