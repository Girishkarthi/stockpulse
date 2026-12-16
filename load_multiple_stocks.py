import yfinance as yf
import pandas as pd
import sqlite3

stocks = ["AAPL", "MSFT", "TSLA", "GOOGL"]

all_data = []

for stock in stocks:
    print(f"Downloading {stock}...")

    df = yf.download(
        stock,
        period="1mo",
        auto_adjust=True
    )

    df.reset_index(inplace=True)

    # Flatten columns
    df.columns = [col[0] if isinstance(col, tuple) else col for col in df.columns]

    df["Ticker"] = stock

    all_data.append(df)

final_df = pd.concat(all_data, ignore_index=True)

conn = sqlite3.connect("stockpulse.db")

final_df.to_sql(
    "stock_prices",
    conn,
    if_exists="replace",
    index=False
)

conn.close()

print(f"Loaded {len(final_df)} rows!")