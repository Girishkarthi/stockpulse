import streamlit as st
import pandas as pd
import sqlite3

# Connect
conn = sqlite3.connect("stockpulse.db")

# Load data
df = pd.read_sql(
    "SELECT * FROM stock_prices",
    conn
)

conn.close()

# Title
st.title("📈 StockPulse Dashboard")

# Metrics
col1, col2 = st.columns(2)

with col1:
    st.metric("Records Loaded", len(df))

with col2:
    st.metric("Stocks", df["Ticker"].nunique())

# Dropdown
ticker = st.selectbox(
    "Select Stock",
    sorted(df["Ticker"].unique())
)
# Filter selected stock
filtered_df = df[df["Ticker"] == ticker]
latest_price = filtered_df.iloc[-1]["Close"]

st.metric(
    "Latest Closing Price",
    f"${latest_price:.2f}"
)
col1, col2, col3 = st.columns(3)

with col1:
    st.metric(
        "Highest Close",
        round(filtered_df["Close"].max(), 2)
    )

with col2:
    st.metric(
        "Lowest Close",
        round(filtered_df["Close"].min(), 2)
    )

with col3:
    st.metric(
        "Average Close",
        round(filtered_df["Close"].mean(), 2)
    )

# Show table
st.subheader(f"{ticker} Stock Data")

st.dataframe(filtered_df)

# Create chart data
chart_df = filtered_df[["Date", "Close"]].copy()

chart_df["Date"] = pd.to_datetime(chart_df["Date"])

chart_df = chart_df.set_index("Date")

# Show chart
st.subheader(f"{ticker} Closing Price Trend")

st.line_chart(chart_df["Close"])
st.subheader(f"{ticker} Trading Volume")

volume_df = filtered_df.copy()

volume_df["Date"] = pd.to_datetime(volume_df["Date"])

volume_df = volume_df.set_index("Date")

st.bar_chart(volume_df["Volume"])