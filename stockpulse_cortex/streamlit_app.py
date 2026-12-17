import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="StockPulse AI Analytics", page_icon="📈", layout="wide")
st.title("📈 StockPulse — Snowflake Market & News Intelligence Assistant")
st.caption("Automated NSE Market Analytics querying Snowflake dbt Marts + Live Airflow News Feed")

session = get_active_session()

if "messages" not in st.session_state:
    st.session_state.messages = []

for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])
        if msg.get("df") is not None:
            st.dataframe(msg["df"], use_container_width=True)

if prompt := st.chat_input("Ask about NSE stock prices, 5D/20D SMA, or recent news (e.g., INFY.NS, RELIANCE.NS)..."):
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)

    with st.chat_message("assistant"):
        with st.spinner("Querying Snowflake dbt marts & live market news..."):
            mart_df = session.sql("""
                SELECT TICKER, TRADE_DATE, CLOSE_PRICE, DAILY_RETURN_PCT, SMA_5D, SMA_20D, VOLUME
                FROM STOCKPULSE_DB.STOCK_ANALYTICS.MART_STOCK_PERFORMANCE
                QUALIFY ROW_NUMBER() OVER (PARTITION BY TICKER ORDER BY TRADE_DATE DESC) = 1
                ORDER BY TICKER
            """).to_pandas()

            tickers = ["RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS"]
            mentioned = [t for t in tickers if t.split(".")[0].lower() in prompt.lower() or t.lower() in prompt.lower()]
            target_tickers = mentioned if mentioned else tickers

            filtered_df = mart_df[mart_df["TICKER"].isin(target_tickers)]

            summary_lines = ["### 📊 Latest NSE Market Performance Summary"]
            for _, row in filtered_df.iterrows():
                ret = f"{row['DAILY_RETURN_PCT']:+.2f}%" if row["DAILY_RETURN_PCT"] is not None else "N/A"
                sma5 = f"₹{row['SMA_5D']:,.2f}" if row["SMA_5D"] is not None else "N/A"
                sma20 = f"₹{row['SMA_20D']:,.2f}" if row["SMA_20D"] is not None else "N/A"
                trend = "Bullish (Above 5D SMA)" if row["SMA_5D"] and row["CLOSE_PRICE"] >= row["SMA_5D"] else "Consolidating (Below 5D SMA)"
                summary_lines.append(
                    f"- **{row['TICKER']}** ({row['TRADE_DATE']}): Close **₹{row['CLOSE_PRICE']:,.2f}** ({ret}) | "
                    f"5D SMA: **{sma5}** | 20D SMA: **{sma20}** — *{trend}*"
                )

            news_blocks = []
            for t in target_tickers:
                res = session.sql(f"SELECT STOCKPULSE_DB.STOCK_ANALYTICS.GET_RECENT_STOCK_NEWS('{t}')").collect()
                if res and res[0][0] and "No recent news" not in res[0][0]:
                    news_blocks.append(f"**{t}:**\n{res[0][0]}")

            if news_blocks:
                summary_lines.append("\n### 📰 Latest Market Headlines (Airflow Live Feed)")
                summary_lines.extend(news_blocks)

            answer = "\n".join(summary_lines)
            st.markdown(answer)
            st.dataframe(filtered_df, use_container_width=True)

            st.session_state.messages.append({
                "role": "assistant",
                "content": answer,
                "df": filtered_df
            })
