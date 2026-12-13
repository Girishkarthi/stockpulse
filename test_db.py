import yfinance as yf
import pandas as pd
import sqlite3

print("Downloading stock data...")

df = yf.download(
    "AAPL",
    period="1mo",
    auto_adjust=True
)

df.reset_index(inplace=True)

conn = sqlite3.connect("stockpulse.db")

df.to_sql(
    "stock_prices",
    conn,
    if_exists="replace",
    index=False
)

conn.close()

print(f"Loaded {len(df)} rows successfully!")