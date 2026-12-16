from datetime import datetime
import os
from pptx import Presentation
from pptx.util import Inches, Pt
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

def build_stockpulse_ppt():
    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    query = """
    SELECT
        TICKER,
        TRADE_DATE,
        CLOSE_PRICE,
        DAILY_RETURN_PCT,
        SMA_5D,
        SMA_20D,
        VOLUME
    FROM MART_STOCK_PERFORMANCE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY TICKER ORDER BY TRADE_DATE DESC) = 1
    ORDER BY TICKER;
    """
    records = hook.get_records(query)
    if not records:
        raise ValueError("No rows returned from MART_STOCK_PERFORMANCE.")

    prs = Presentation()

    # Slide 1: Title Slide
    title_slide = prs.slides.add_slide(prs.slide_layouts[0])
    title_slide.shapes.title.text = "StockPulse Daily Market Summary"
    title_slide.placeholders[1].text = (
        f"Automated Snowflake + dbt Analytics Report\n"
        f"Generated on {datetime.now().strftime('%Y-%m-%d %H:%M IST')}"
    )

    # Slide 2: Market Performance Table
    table_slide = prs.slides.add_slide(prs.slide_layouts[5])
    table_slide.shapes.title.text = "Latest NSE Closing Prices & Technicals"

    headers = ["Ticker", "Trade Date", "Close (INR)", "Daily Return %", "5D SMA", "20D SMA", "Volume"]
    rows_count = len(records) + 1
    cols_count = len(headers)

    table_shape = table_slide.shapes.add_table(
        rows_count, cols_count, Inches(0.5), Inches(1.5), Inches(9.0), Inches(0.6 * rows_count)
    )
    table = table_shape.table

    for col_idx, text in enumerate(headers):
        cell = table.cell(0, col_idx)
        cell.text = text
        cell.text_frame.paragraphs[0].font.bold = True
        cell.text_frame.paragraphs[0].font.size = Pt(12)

    for row_idx, row in enumerate(records, start=1):
        formatted_vals = [
            str(row[0]),
            str(row[1]),
            f"{row[2]:,.2f}",
            f"{row[3]:+.2f}%" if row[3] is not None else "N/A",
            f"{row[4]:,.2f}" if row[4] is not None else "N/A",
            f"{row[5]:,.2f}" if row[5] is not None else "N/A",
            f"{row[6]:,}",
        ]
        for col_idx, val in enumerate(formatted_vals):
            cell = table.cell(row_idx, col_idx)
            cell.text = val
            cell.text_frame.paragraphs[0].font.size = Pt(11)

    os.makedirs("/opt/airflow/output", exist_ok=True)
    out_path = f"/opt/airflow/output/stockpulse_summary_{datetime.now().strftime('%Y%m%d')}.pptx"
    prs.save(out_path)
    print(f"Saved PowerPoint summary to {out_path}")
    return out_path

if __name__ == "__main__":
    build_stockpulse_ppt()
