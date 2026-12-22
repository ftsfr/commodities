"""
Load the GSCI indices and compute their monthly returns.
"""

import pandas as pd
import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"


def reaches_month_end(date):
    """Whether data whose last date is `date` cover the last business day of its month.

    Holidays are not considered: if the last weekday of the month is a holiday, a
    final month that ends the day before counts as incomplete.
    """
    last_business_day = pd.offsets.BMonthEnd().rollback(date + pd.offsets.MonthEnd(0))
    return date >= last_business_day


def load_gsci_data(data_dir=DATA_DIR):
    """Load GSCI data and compute monthly returns, without an incomplete last month."""
    df = pd.read_parquet(data_dir / "gsci_indices.parquet")
    df["Date"] = pd.to_datetime(df["index"])
    df = df.sort_values("Date")
    df = df.drop(columns="index")

    df_monthly = df.groupby(df["Date"].dt.to_period("M")).last().reset_index(drop=True)
    if not reaches_month_end(df_monthly["Date"].iloc[-1]):
        df_monthly = df_monthly.iloc[:-1].copy()
    index_cols = [col for col in df_monthly.columns if col.endswith("_PX_LAST")]

    for col in index_cols:
        df_monthly[col + "_Return"] = df_monthly[col].pct_change(fill_method=None)

    df_monthly["yyyymm"] = df_monthly["Date"].dt.strftime("%Y%m")
    df_return = df_monthly.drop(columns=index_cols).set_index("yyyymm")

    return df_return
